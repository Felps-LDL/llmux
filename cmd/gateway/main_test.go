package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Felps-LDL/llmux/internal/store"
)

// fakeEnv devolve um getenv que lê de um map, para o teste controlar o
// ambiente sem t.Setenv (que altera o processo inteiro e impede t.Parallel).
func fakeEnv(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

func TestLoadSettings(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		// Garante que o binário sobe sem nenhuma variável definida, que é o
		// caso do container rodando com config mínima.
		{name: "sem variável usa o default", env: nil, want: defaultAddr},
		// Garante que a variável realmente tem efeito; sem este caso, um
		// loadSettings que ignorasse o ambiente passaria no teste acima.
		{name: "LLMUX_ADDR sobrescreve o default", env: map[string]string{"LLMUX_ADDR": ":9090"}, want: ":9090"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := loadSettings(fakeEnv(tt.env)).Addr
			if got != tt.want {
				t.Errorf("Addr = %q, want %q", got, tt.want)
			}
		})
	}
}

const testConfig = `{
	"attempt_timeout": "30s",
	"breaker": {"threshold": 5, "cooldown": "1m"},
	"rate_limit": {"requests_per_minute": 60, "tokens_per_minute": 100000},
	"batch": {"lines_per_day": 5000, "max_tokens_per_line": 1024, "attempt_timeout": "5m"},
	"cache": {"ttl": "1h"},
	"models": {"fast": [{"provider": "ollama", "model": "m"}]},
	"prices": [{"provider": "ollama", "model": "m", "input_per_million": 0, "output_per_million": 0}],
	"providers": {"ollama": {"base_url": "http://localhost:11434"}}
}`

// O Postgres sobe sob demanda e uma vez só: os testes que não usam banco não pagam
// os segundos da subida, e os que usam dividem o mesmo container.
var (
	pgOnce      sync.Once
	pgContainer *postgres.PostgresContainer
	pgURL       string
	pgErr       error
)

func databaseURL(t *testing.T) string {
	t.Helper()
	pgOnce.Do(func() {
		ctx := context.Background()
		pgContainer, pgErr = postgres.Run(ctx, "postgres:18-alpine",
			postgres.WithDatabase("llmux"), postgres.WithUsername("llmux"), postgres.WithPassword("llmux"),
			postgres.BasicWaitStrategies())
		if pgErr == nil {
			pgURL, pgErr = pgContainer.ConnectionString(ctx, "sslmode=disable")
		}
	})
	if pgErr != nil {
		t.Fatalf("subindo o Postgres: %v", pgErr)
	}
	return pgURL
}

func TestMain(m *testing.M) {
	code := m.Run()
	if pgContainer != nil {
		_ = testcontainers.TerminateContainer(pgContainer)
	}
	os.Exit(code)
}

func TestRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(testConfig), 0o600); err != nil {
		t.Fatalf("escrevendo config: %v", err)
	}

	// Cancelado de antemão: run sobe e encerra na hora, como se tivesse recebido um
	// sinal. A porta 0 pede uma porta livre, para o teste não depender de nenhuma.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	var out bytes.Buffer
	err := run(ctx, nil, fakeEnv(map[string]string{
		"LLMUX_CONFIG":       path,
		"LLMUX_ADDR":         "127.0.0.1:0",
		"LLMUX_METRICS_ADDR": "127.0.0.1:0",
		"LLMUX_DATABASE_URL": databaseURL(t),
		// Uma porta sem Redis: o gateway precisa subir mesmo assim, com um aviso,
		// porque o rate limit falha aberto.
		"LLMUX_REDIS_URL": "redis://127.0.0.1:1/0",
		// E sem broker: o gateway sobe, e os eventos iriam para a contingência.
		"LLMUX_RABBITMQ_URL": "amqp://guest:guest@127.0.0.1:1/",
	}), &out)
	if err != nil {
		t.Fatalf("run() erro inesperado: %v", err)
	}
	if !strings.Contains(out.String(), "Redis indisponível") {
		t.Errorf("saída = %q, want o aviso do Redis indisponível", out.String())
	}

	// A saída é JSON: o endereço é um campo, e não um texto solto.
	if !strings.Contains(out.String(), `"addr":"127.0.0.1:`) || !strings.Contains(out.String(), `"metrics_addr":"127.0.0.1:`) {
		t.Errorf("saída = %q, deveria conter os campos addr e metrics_addr", out.String())
	}
}

// Verifica que o gateway não sobe sem as variáveis dos serviços. Sem o banco não
// há autenticação, e um gateway aberto por esquecimento de uma variável é o pior
// resultado possível. Sem a do Redis, o rate limit ficaria desligado em silêncio.
func TestRunNaoSobeSemVariaveisDosServicos(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(testConfig), 0o600); err != nil {
		t.Fatalf("escrevendo config: %v", err)
	}

	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{name: "sem banco", env: map[string]string{}, want: "LLMUX_DATABASE_URL"},
		{name: "sem Redis", env: map[string]string{"LLMUX_DATABASE_URL": databaseURL(t)}, want: "LLMUX_REDIS_URL"},
		{name: "sem RabbitMQ", env: map[string]string{"LLMUX_DATABASE_URL": databaseURL(t), "LLMUX_REDIS_URL": "redis://127.0.0.1:1/0"}, want: "LLMUX_RABBITMQ_URL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.env["LLMUX_CONFIG"] = path
			tt.env["LLMUX_ADDR"] = "127.0.0.1:0"
			tt.env["LLMUX_METRICS_ADDR"] = "127.0.0.1:0"
			err := run(t.Context(), nil, fakeEnv(tt.env), io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("erro = %v, want um erro citando %s", err, tt.want)
			}
		})
	}
}

// Verifica o ciclo de vida de uma chave pela linha de comando, contra o banco de
// verdade: a chave impressa por create é a que o store encontra, e revoke a tira
// de circulação. É o caminho que um operador usa, sem interface de administração.
func TestKeysCriaERevoga(t *testing.T) {
	env := fakeEnv(map[string]string{"LLMUX_DATABASE_URL": databaseURL(t)})

	var out bytes.Buffer
	if err := run(t.Context(), []string{"keys", "create", "-name", "cliente-a"}, env, &out); err != nil {
		t.Fatalf("keys create: %v", err)
	}
	var id int64
	var secret string
	for line := range strings.SplitSeq(out.String(), "\n") {
		if v, ok := strings.CutPrefix(line, "key="); ok {
			secret = v
		}
		if v, ok := strings.CutPrefix(line, "id="); ok {
			_, _ = fmt.Sscanf(v, "%d", &id)
		}
	}
	if secret == "" || id == 0 {
		t.Fatalf("saída de create sem id ou chave: %q", out.String())
	}

	pool, err := pgxpool.New(t.Context(), databaseURL(t))
	if err != nil {
		t.Fatalf("conectando: %v", err)
	}
	defer pool.Close()
	st := store.New(pool)
	if _, err := st.LookupKey(t.Context(), secret); err != nil {
		t.Fatalf("a chave impressa não foi encontrada: %v", err)
	}

	if err := run(t.Context(), []string{"keys", "revoke", "-id", fmt.Sprint(id)}, env, io.Discard); err != nil {
		t.Fatalf("keys revoke: %v", err)
	}
	if _, err := st.LookupKey(t.Context(), secret); !errors.Is(err, store.ErrKeyNotFound) {
		t.Errorf("após revoke: erro = %v, want %v", err, store.ErrKeyNotFound)
	}
}

// Erros de uso não podem depender do banco: o ambiente aqui não tem
// LLMUX_DATABASE_URL, e o erro precisa ser o de uso, não o da variável.
func TestKeysRecusaUsoErradoSemTocarNoBanco(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "sem subcomando", args: []string{"keys"}, want: "uso:"},
		{name: "subcomando desconhecido", args: []string{"keys", "delete"}, want: "uso:"},
		{name: "create sem nome", args: []string{"keys", "create"}, want: "-name"},
		{name: "revoke sem id", args: []string{"keys", "revoke"}, want: "-id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := run(t.Context(), tt.args, fakeEnv(nil), io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("erro = %v, want um erro citando %q", err, tt.want)
			}
		})
	}
}

// syncBuffer deixa o teste ler o log enquanto o gateway escreve.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Verifica o que o Kubernetes vê num rollout: com o SIGTERM, o pod deixa de estar pronto
// na hora, mas segue vivo enquanto o pedido em andamento termina e enquanto o emissor
// insiste no broker, que aqui está fora e usa os 10 s da etapa 2 do ADR 0006.
func TestDesligamentoDeixaDeEstarProntoESegueVivo(t *testing.T) {
	called, release := make(chan struct{}), make(chan struct{})
	ollama := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(called)
		<-release
		_, _ = io.WriteString(w, `{"message":{"role":"assistant","content":"olá"},"done":true,"done_reason":"stop","prompt_eval_count":1,"eval_count":1}`)
	}))
	defer ollama.Close()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, fmt.Appendf(nil, `{
		"attempt_timeout": "30s", "breaker": {"threshold": 5, "cooldown": "1m"},
		"rate_limit": {"requests_per_minute": 60, "tokens_per_minute": 100000},
		"batch": {"lines_per_day": 5000, "max_tokens_per_line": 1024, "attempt_timeout": "5m"},
		"cache": {"ttl": "1h"}, "providers": {"ollama": {"base_url": %q}},
		"models": {"fast": [{"provider": "ollama", "model": "m"}]},
		"prices": [{"provider": "ollama", "model": "m", "input_per_million": 0, "output_per_million": 0}]
	}`, ollama.URL), 0o600); err != nil {
		t.Fatal(err)
	}

	env := fakeEnv(map[string]string{
		"LLMUX_CONFIG": path, "LLMUX_ADDR": "127.0.0.1:0", "LLMUX_METRICS_ADDR": "127.0.0.1:0",
		"LLMUX_DATABASE_URL": databaseURL(t), "LLMUX_REDIS_URL": "redis://127.0.0.1:1/0",
		"LLMUX_RABBITMQ_URL": "amqp://guest:guest@127.0.0.1:1/",
	})
	ctx, sigterm := context.WithCancel(t.Context())
	defer sigterm()
	var out syncBuffer
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil, env, &out) }()
	field := func(name string) string {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if _, rest, ok := strings.Cut(out.String(), `"`+name+`":"`); ok {
				return rest[:strings.Index(rest, `"`)]
			}
		}
		t.Fatalf("o gateway não subiu: %s", out.String())
		return ""
	}
	addr, adm := field("addr"), field("metrics_addr")
	status := func(path string) int {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adm+path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for deadline := time.Now().Add(5 * time.Second); status("/readyz") != 200; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("o gateway não ficou pronto")
		}
	}

	pool, err := pgxpool.New(t.Context(), databaseURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	secret, _, err := store.New(pool).CreateKey(t.Context(), "desligamento", store.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	answered := make(chan int, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+addr+"/v1/chat/completions",
			strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"oi"}]}`))
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			answered <- 0
			return
		}
		_ = resp.Body.Close()
		answered <- resp.StatusCode
	}()
	<-called

	sigterm()
	if r, h := status("/readyz"), status("/healthz"); r != 503 || h != 200 {
		t.Errorf("com um pedido em andamento: readyz = %d, healthz = %d; want 503 e 200", r, h)
	}
	close(release)
	if code := <-answered; code != 200 {
		t.Errorf("pedido em andamento = %d, want 200", code)
	}
	time.Sleep(time.Second)
	if h, m := status("/healthz"), status("/metrics"); h != 200 || m != 200 {
		t.Errorf("com o emissor drenando: healthz = %d, metrics = %d; want 200", h, m)
	}
	if err := <-done; err != nil {
		t.Errorf("run = %v", err)
	}
	var spilled int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM usage_outbox`).Scan(&spilled); err != nil || spilled != 1 {
		t.Errorf("contingência = (%d, %v), want 1", spilled, err)
	}
}

// Verifica que o processo responde que está vivo enquanto espera o banco, e que não está
// pronto: uma migration longa não pode parecer um processo morto. O banco aqui aceita a
// conexão e nunca responde.
func TestVivoEnquantoEsperaOBanco(t *testing.T) {
	db, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	free, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	adm := free.Addr().String()
	_ = free.Close()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(testConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- run(t.Context(), nil, fakeEnv(map[string]string{
			"LLMUX_CONFIG": path, "LLMUX_METRICS_ADDR": adm, "LLMUX_REDIS_URL": "redis://127.0.0.1:1/0",
			"LLMUX_RABBITMQ_URL": "amqp://x", "LLMUX_DATABASE_URL": "postgres://x:x@" + db.Addr().String() + "/x?sslmode=disable",
		}), io.Discard)
	}()
	status := func(path string) int {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+adm+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for deadline := time.Now().Add(5 * time.Second); status("/healthz") != 200; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("sem resposta em /healthz com o banco parado")
		}
	}
	if r := status("/readyz"); r != 503 {
		t.Errorf("readyz = %d, want 503", r)
	}
	if err := <-done; err == nil {
		t.Error("run = nil com o banco parado")
	}
}
