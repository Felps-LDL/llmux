package acceptance_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// fakeOllama fala o protocolo do Ollama. O conteúdo do pedido decide a resposta:
// "recusa" é um 400, "cai" é um 500, "devagar" passa do prazo online, e "trava" não
// responde na primeira vez.
type fakeOllama struct {
	mu      sync.Mutex
	calls   map[string]int
	blocked chan struct{}
}

func (f *fakeOllama) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Messages []struct{ Content string }
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	content := req.Messages[0].Content
	f.mu.Lock()
	f.calls[content]++
	n := f.calls[content]
	f.mu.Unlock()
	switch {
	case strings.HasPrefix(content, "recusa"):
		w.WriteHeader(http.StatusBadRequest)
	case strings.HasPrefix(content, "cai"):
		w.WriteHeader(http.StatusInternalServerError)
	case strings.HasPrefix(content, "trava") && n == 1:
		f.blocked <- struct{}{}
		<-r.Context().Done()
	default:
		if strings.HasPrefix(content, "devagar") {
			time.Sleep(time.Second)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"message": map[string]string{"role": "assistant", "content": "eco: " + content},
			"done":    true, "done_reason": "stop", "prompt_eval_count": 10, "eval_count": 5,
		})
	}
}

func (f *fakeOllama) count(content string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[content]
}

// workerBinary é o binário de verdade do worker, para o teste poder matá-lo com SIGKILL:
// uma goroutine não morre no meio de uma chamada.
type workerBinary struct {
	path, queue, config, dsn, broker, metrics string
}

func (w workerBinary) start(t *testing.T) (kill func()) {
	t.Helper()
	// Sem o cancelamento do teste: quem mata o processo é kill.
	cmd := exec.CommandContext(context.Background(), w.path)
	cmd.Env = append(os.Environ(), "LLMUX_DATABASE_URL="+w.dsn, "LLMUX_RABBITMQ_URL="+w.broker,
		"LLMUX_WORKER_QUEUE="+w.queue, "LLMUX_CONFIG="+w.config, "LLMUX_METRICS_ADDR="+w.metrics)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatalf("subindo o worker: %v", err)
	}
	var once sync.Once
	kill = func() { once.Do(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) }
	t.Cleanup(func() {
		kill()
		if t.Failed() {
			t.Logf("worker:\n%s", out.String())
		}
	})
	return kill
}

type outLine struct {
	CustomID string `json:"custom_id"`
	Response *struct {
		StatusCode int `json:"status_code"`
		Body       struct {
			Choices []struct{ Message struct{ Content string } }
		}
	}
	Error *struct{ Code string }
}

func parseOutput(t *testing.T, content []byte) []outLine {
	t.Helper()
	var lines []outLine
	dec := json.NewDecoder(bytes.NewReader(content))
	for {
		var l outLine
		err := dec.Decode(&l)
		if errors.Is(err, io.EOF) {
			return lines
		}
		if err != nil {
			t.Fatalf("saída inválida: %v\n%s", err, content)
		}
		lines = append(lines, l)
	}
}

// O critério de aceitação do ADR 0007, com o SDK oficial da OpenAI, o RabbitMQ, o
// Postgres e o binário do worker. Só o servidor do Ollama é falso.
func TestLotesComOSDKDaOpenAI(t *testing.T) {
	ctx := t.Context()
	dsn, broker := startInfra(t)
	dir := t.TempDir()

	ollama := &fakeOllama{calls: map[string]int{}, blocked: make(chan struct{}, 10)}
	ollamaSrv := httptest.NewServer(ollama)
	t.Cleanup(ollamaSrv.Close)
	cfg := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfg, fmt.Appendf(nil, `{
		"attempt_timeout": "200ms", "breaker": {"threshold": 1000, "cooldown": "1s"},
		"rate_limit": {"requests_per_minute": 60, "tokens_per_minute": 100000},
		"batch": {"lines_per_day": 100, "max_tokens_per_line": 100, "attempt_timeout": "1m"},
		"cache": {"ttl": "1h"},
		"providers": {"ollama": {"base_url": %q}},
		"models": {"fast": [{"provider": "ollama", "model": "m"}]},
		"prices": [{"provider": "ollama", "model": "m", "input_per_million": 100, "output_per_million": 200}]
	}`, ollamaSrv.URL), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "worker")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", bin, "../../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("compilando o worker: %v\n%s", err, out)
	}
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsAddr := ln.Addr().String()
	_ = ln.Close()
	w := workerBinary{path: bin, queue: "batch", config: cfg, dsn: dsn, broker: broker, metrics: metricsAddr}

	pool, err := store.Open(dsn)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(pool.Close)
	st := store.New(pool)
	publisher := queue.NewBatchPublisher(broker)
	t.Cleanup(func() { _ = publisher.Close() })
	gateway := httptest.NewServer(api.New(api.Options{
		Router: router.New(nil, time.Second, router.BreakerConfig{Threshold: 1, Cooldown: time.Second}),
		Keys:   st, Files: st, Batches: st, BatchLines: publisher,
		BatchLimits: api.BatchLimits{LinesPerDay: 100, MaxTokensPerLine: 100},
	}).Handler())
	t.Cleanup(gateway.Close)

	client := func(name string, limits store.Limits) *openai.Client {
		t.Helper()
		secret, _, err := st.CreateKey(ctx, name, limits)
		if err != nil {
			t.Fatal(err)
		}
		return new(openai.NewClient(option.WithBaseURL(gateway.URL+"/v1"), option.WithAPIKey(secret)))
	}
	create := func(c *openai.Client, prompts ...string) (*openai.Batch, error) {
		t.Helper()
		var input bytes.Buffer
		for i, p := range prompts {
			fmt.Fprintf(&input, `{"custom_id":"c%d","method":"POST","url":"/v1/chat/completions","body":{"model":"fast","max_tokens":50,"messages":[{"role":"user","content":%q}]}}`+"\n", i, p)
		}
		f, err := c.Files.New(ctx, openai.FileNewParams{File: openai.File(&input, "lote.jsonl", "application/jsonl"), Purpose: openai.FilePurposeBatch})
		if err != nil {
			t.Fatalf("Files.New: %v", err)
		}
		return c.Batches.New(ctx, openai.BatchNewParams{InputFileID: f.ID, Endpoint: "/v1/chat/completions", CompletionWindow: "24h"})
	}
	finish := func(c *openai.Client, id string) *openai.Batch {
		t.Helper()
		var b *openai.Batch
		waitFor(t, "o lote terminar", 90*time.Second, func() bool {
			var err error
			if b, err = c.Batches.Get(ctx, id); err != nil {
				t.Fatalf("Batches.Get: %v", err)
			}
			return b.Status == openai.BatchStatusCompleted
		})
		return b
	}
	content := func(c *openai.Client, id string) []byte {
		t.Helper()
		resp, err := c.Files.Content(ctx, id)
		if err != nil {
			t.Fatalf("Files.Content(%s): %v", id, err)
		}
		defer func() { _ = resp.Body.Close() }()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	wantStatus := func(what string, err error, status int) {
		t.Helper()
		var apiErr *openai.Error
		if !errors.As(err, &apiErr) || apiErr.StatusCode != status {
			t.Errorf("%s: erro = %v, want %d", what, err, status)
		}
	}

	kill := w.start(t)
	owner, other := client("dono", store.Limits{}), client("outra", store.Limits{})

	t.Run("saída e erros", func(t *testing.T) {
		// 1. cria o lote; 3. uma linha recusada e uma que sempre falha não o derrubam.
		b, err := create(owner, "a", "recusa", "devagar", "cai", "c")
		if err != nil {
			t.Fatalf("Batches.New: %v", err)
		}
		b = finish(owner, b.ID)
		if b.RequestCounts.Total != 5 || b.RequestCounts.Completed != 3 || b.RequestCounts.Failed != 2 {
			t.Errorf("contagens = %+v", b.RequestCounts)
		}
		// 2. cada custom_id uma vez, na ordem da entrada.
		output := content(owner, b.OutputFileID)
		var got []string
		for _, l := range parseOutput(t, output) {
			if l.Response == nil || l.Response.StatusCode != 200 || len(l.Response.Body.Choices) != 1 {
				t.Fatalf("linha = %+v", l)
			}
			got = append(got, l.CustomID+"="+l.Response.Body.Choices[0].Message.Content)
		}
		if want := "[c0=eco: a c2=eco: devagar c4=eco: c]"; fmt.Sprint(got) != want {
			t.Errorf("saída = %v, want %s", got, want)
		}
		got = nil
		for _, l := range parseOutput(t, content(owner, b.ErrorFileID)) {
			if l.Error == nil {
				t.Fatalf("linha = %+v", l)
			}
			got = append(got, l.CustomID+"="+l.Error.Code)
		}
		if want := "[c1=provider_rejected c3=provider_unavailable]"; fmt.Sprint(got) != want {
			t.Errorf("erros = %v, want %s", got, want)
		}
		// Um segundo passa do prazo online (200 ms) e cabe no do lote (1 min).
		if n := ollama.count("devagar"); n != 1 {
			t.Errorf("chamadas da linha lenta = %d, want 1", n)
		}
		if ollama.count("recusa") != 1 || ollama.count("cai") != 5 {
			t.Errorf("chamadas: recusa %d, cai %d; want 1 e 5", ollama.count("recusa"), ollama.count("cai"))
		}
		// 6. duas leituras, bytes idênticos.
		if !bytes.Equal(output, content(owner, b.OutputFileID)) {
			t.Error("duas leituras da saída diferem")
		}
		// 5. outra chave não enxerga nada do lote.
		_, err = other.Batches.Get(ctx, b.ID)
		wantStatus("lote de outra chave", err, http.StatusNotFound)
		resp, err := other.Files.Content(ctx, b.OutputFileID)
		if resp != nil {
			_ = resp.Body.Close()
		}
		wantStatus("saída de outra chave", err, http.StatusNotFound)
	})

	// 4. um worker morto com SIGKILL no meio de 4 chamadas.
	t.Run("worker morto no meio", func(t *testing.T) {
		b, err := create(owner, "trava 0", "trava 1", "trava 2", "trava 3", "d", "e")
		if err != nil {
			t.Fatalf("Batches.New: %v", err)
		}
		for range 4 {
			select {
			case <-ollama.blocked:
			case <-time.After(30 * time.Second):
				t.Fatal("as 4 chamadas não chegaram ao provedor")
			}
		}
		kill()
		w.start(t)
		b = finish(owner, b.ID)
		var ids []string
		for _, l := range parseOutput(t, content(owner, b.OutputFileID)) {
			ids = append(ids, l.CustomID)
		}
		if want := "[c0 c1 c2 c3 c4 c5]"; fmt.Sprint(ids) != want {
			t.Errorf("saída = %v, want %s", ids, want)
		}
		if n := count(t, pool, `SELECT COALESCE(sum(unclosed_attempts), 0)::int FROM batch_lines WHERE batch_id = $1`, b.ID); n != 4 {
			t.Errorf("tentativas sem fechar = %d, want 4", n)
		}
		// 10 × 100 + 5 × 200 = 2.000 picodólares por linha, uma vez cada.
		if n := count(t, pool, `SELECT COALESCE(sum(cost_picodollars), 0)::int FROM usage_events e JOIN batch_lines l ON l.id = e.request_id WHERE l.batch_id = $1`, b.ID); n != 12_000 {
			t.Errorf("custo = %d, want 12000", n)
		}
		if got := scrape(t, "http://"+metricsAddr+"/metrics"); !strings.Contains(got, "llm_batch_possible_double_charges_total 4\n") {
			t.Error("o contador de cobrança dupla não marcou 4")
		}
	})

	// 7. acima da cota.
	t.Run("acima da cota", func(t *testing.T) {
		_, err := create(client("pequena", store.Limits{BatchLinesPerDay: 2}), "a", "b", "c")
		wantStatus("acima da cota", err, http.StatusTooManyRequests)
	})
}

// Verifica a separação das filas com os binários: o de lote não toca na fila de uso, por
// mais que ela cresça, e o de uso sobe sem config nem chave de provedor e a esvazia.
func TestWorkersConsomemFilasSeparadas(t *testing.T) {
	dsn, broker := startInfra(t)
	bin := filepath.Join(t.TempDir(), "worker")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("compilando o worker: %v\n%s", err, out)
	}
	pool, err := store.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, key, err := store.New(pool).CreateKey(t.Context(), "filas", store.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	pub := queue.NewPublisher(broker)
	t.Cleanup(func() { _ = pub.Close() })
	e := usage.Event{Version: usage.EventVersion, ID: usage.NewEventID(), CreatedAt: time.Now(), APIKeyID: key.ID}
	if _, err := pub.Publish(t.Context(), []usage.Event{e}); err != nil {
		t.Fatal(err)
	}
	inspector := queue.NewInspector(broker)
	t.Cleanup(func() { _ = inspector.Close() })
	depth := func() int {
		d, err := inspector.Depths()
		if err != nil {
			t.Fatal(err)
		}
		return d[queue.UsageQueue]
	}

	batch := workerBinary{path: bin, queue: "batch", config: "../../config.example.json", dsn: dsn, broker: broker, metrics: "127.0.0.1:0"}
	kill := batch.start(t)
	time.Sleep(3 * time.Second)
	if n := count(t, pool, `SELECT count(*) FROM usage_events`); n != 0 || depth() != 1 {
		t.Errorf("com o worker de lote: %d gravados e %d na fila, want 0 e 1", n, depth())
	}
	kill()

	workerBinary{path: bin, queue: "usage", config: "/nao/existe", dsn: dsn, broker: broker, metrics: "127.0.0.1:0"}.start(t)
	waitFor(t, "o worker de uso gravar", 20*time.Second, func() bool {
		return count(t, pool, `SELECT count(*) FROM usage_events`) == 1
	})
}

func scrape(t *testing.T, url string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("lendo métricas: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
