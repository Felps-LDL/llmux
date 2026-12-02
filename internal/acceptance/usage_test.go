// Package acceptance verifica as decisões de arquitetura de ponta a ponta, com as
// peças de verdade: um teste aqui não prova uma função, prova um ADR.
package acceptance_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/emitter"
	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/provider/fake"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
	"github.com/Felps-LDL/llmux/internal/worker"
)

// proxy fica entre os processos e o RabbitMQ. Desligado, ele recusa conexões novas e
// corta as existentes, que é o que o gateway e o worker veem quando o broker cai. Um
// proxy, e não parar o container: o broker volta em milissegundos e na mesma porta.
type proxy struct {
	target string
	addr   string

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	p := &proxy{target: target, addr: ln.Addr().String(), conns: map[net.Conn]struct{}{}}
	p.serve(ln)
	t.Cleanup(p.down)
	return p
}

func (p *proxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.pipe(c)
		}
	}()
}

func (p *proxy) pipe(c net.Conn) {
	upstream, err := new(net.Dialer).DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		_ = c.Close()
		return
	}
	p.mu.Lock()
	p.conns[c], p.conns[upstream] = struct{}{}, struct{}{}
	p.mu.Unlock()
	go func() { _, _ = io.Copy(upstream, c); _ = upstream.Close(); _ = c.Close() }()
	_, _ = io.Copy(c, upstream)
	_ = c.Close()
	_ = upstream.Close()
}

// down derruba o broker para quem está do lado de cá do proxy.
func (p *proxy) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	for c := range p.conns {
		_ = c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
}

// up traz o broker de volta, na mesma porta.
func (p *proxy) up(t *testing.T) {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", p.addr)
	if err != nil {
		t.Fatalf("religando o proxy: %v", err)
	}
	p.serve(ln)
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("esperando: %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// startInfra sobe os mesmos Postgres e RabbitMQ do compose.
func startInfra(t *testing.T) (dsn, brokerURL string) {
	t.Helper()
	ctx := t.Context()
	pg, err := postgres.Run(ctx, "postgres:18-alpine",
		postgres.WithDatabase("llmux"), postgres.WithUsername("llmux"), postgres.WithPassword("llmux"),
		postgres.BasicWaitStrategies())
	if err != nil {
		t.Fatalf("subindo o Postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg) })
	rmq, err := rabbitmq.Run(ctx, "rabbitmq:4.4-management-alpine")
	if err != nil {
		t.Fatalf("subindo o RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rmq) })

	dsn, err = pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("lendo o endereço do Postgres: %v", err)
	}
	brokerURL, err = rmq.AmqpURL(ctx)
	if err != nil {
		t.Fatalf("lendo o endereço do RabbitMQ: %v", err)
	}
	return dsn, brokerURL
}

// O critério de aceitação do ADR 0006, passo a passo e com as peças de verdade: o
// handler HTTP da API, o emissor, o publicador, a contingência no Postgres, o
// consumidor e o handler do worker. Só o provedor de LLM é falso.
//
// O que ele prova, que nenhum teste de peça prova sozinho: com o broker fora, nenhum
// evento de uso se perde; quando ele volta, a contingência é drenada sem ninguém
// mexer; e cada pedido vira exatamente uma linha de uso, mesmo com reentregas.
func TestEventosDeUsoSobrevivemAoBrokerForaDoAr(t *testing.T) {
	ctx := t.Context()
	const requests = 60

	dsn, brokerURL := startInfra(t)
	parsed, err := url.Parse(brokerURL)
	if err != nil {
		t.Fatalf("lendo o endereço do RabbitMQ: %v", err)
	}
	prox := startProxy(t, parsed.Host)
	viaProxy := fmt.Sprintf("amqp://%s@%s/", parsed.User.String(), prox.addr)

	pool, err := store.Open(dsn)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(pool.Close)
	st := store.New(pool)
	secret, key, err := st.CreateKey(ctx, "aceite", store.Limits{})
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}

	// --- o worker ---
	workerCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- queue.NewConsumer(viaProxy, worker.NewHandler(st), queue.ConsumerOptions{
			Prefetch: 20, MinRetry: 20 * time.Millisecond, MaxRetry: 200 * time.Millisecond,
			MinReconnect: 50 * time.Millisecond, MaxReconnect: 200 * time.Millisecond,
		}).Run(workerCtx)
	}()
	t.Cleanup(func() {
		stopWorker()
		if err := <-workerDone; err != nil {
			t.Errorf("o worker terminou com erro: %v", err)
		}
	})

	// --- o gateway: o emissor de verdade, com um buffer pequeno para encher logo ---
	metrics := telemetry.NewMetrics(nil)
	em := emitter.New(queue.NewPublisher(viaProxy), st, metrics, emitter.Options{
		BufferSize: 10, BatchSize: 5, FlushInterval: 20 * time.Millisecond,
		MinBackoff: 20 * time.Millisecond, MaxBackoff: 200 * time.Millisecond,
		DrainInterval: 200 * time.Millisecond, ShutdownPublish: 2 * time.Second, SpillTimeout: 2 * time.Second,
	})
	go em.Run()

	steps := make([]fake.Step, requests)
	for i := range steps {
		steps[i] = fake.Reply(provider.ChatResponse{Content: "olá", Usage: provider.Usage{PromptTokens: 10, CompletionTokens: 5}})
	}
	rt := router.New(map[string][]router.Route{
		"fast": {{Provider: fake.New("fake", steps...), Model: "modelo-fisico"}},
	}, time.Second, router.BreakerConfig{Threshold: 100, Cooldown: time.Minute})
	gateway := api.New(api.Options{
		Router: rt,
		Prices: usage.PriceTable{{Provider: "fake", Model: "modelo-fisico"}: {InputPerMillion: 150_000, OutputPerMillion: 600_000}},
		Keys:   st,
		Usage:  em,
	}).Handler()

	// --- 1. derruba o broker ---
	prox.down()

	// --- 2. pedidos até o buffer encher ---
	for i := range requests {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model": "fast", "messages": [{"role": "user", "content": "oi"}]}`))
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("X-Request-Id", fmt.Sprintf("aceite-%02d", i))
		rec := httptest.NewRecorder()
		gateway.ServeHTTP(rec, req)
		// O pedido é atendido normalmente: o broker fora não pode afetar o cliente.
		if rec.Code != http.StatusOK {
			t.Fatalf("pedido %d com o broker fora: status %d, want 200", i, rec.Code)
		}
	}

	// --- 3. as linhas aparecem na contingência ---
	// Cabem 10 no buffer e 5 no lote parado: o resto foi derramado dentro dos pedidos.
	spilled := count(t, pool, `SELECT count(*) FROM usage_outbox`)
	if spilled < requests-10-5 {
		t.Fatalf("contingência = %d linhas, want ao menos %d", spilled, requests-10-5)
	}
	if n := count(t, pool, `SELECT count(*) FROM usage_events`); n != 0 {
		t.Fatalf("usage_events = %d com o broker fora, want 0", n)
	}
	t.Logf("com o broker fora: %d eventos na contingência, %d na memória", spilled, requests-spilled)

	// --- 4. sobe o broker ---
	prox.up(t)

	// --- 5. a contingência é drenada sozinha ---
	waitFor(t, "a contingência vazia", 30*time.Second, func() bool {
		return count(t, pool, `SELECT count(*) FROM usage_outbox`) == 0
	})

	// --- 6. cada pedido virou exatamente uma linha ---
	waitFor(t, "os eventos gravados pelo worker", 30*time.Second, func() bool {
		return count(t, pool, `SELECT count(*) FROM usage_events`) == requests
	})
	if n := count(t, pool, `SELECT count(DISTINCT request_id) FROM usage_events WHERE api_key_id = $1`, key.ID); n != requests {
		t.Errorf("request_ids distintos = %d, want %d", n, requests)
	}
	// 10 × 150.000 + 5 × 600.000 = 4.500.000 picodólares por pedido.
	if n := count(t, pool, `SELECT count(*) FROM usage_events WHERE cost_picodollars <> 4500000`); n != 0 {
		t.Errorf("%d eventos com custo diferente do calculado à mão", n)
	}

	// --- 7. uma reentrega não duplica ---
	// Republica 10 eventos já gravados, como uma confirmação perdida faria. Sem esta
	// etapa, o teste provaria só que não houve duplicata nesta execução, e não que o
	// worker as absorve.
	rows, err := pool.Query(ctx, `SELECT event_id, created_at, request_id FROM usage_events LIMIT 10`)
	if err != nil {
		t.Fatalf("lendo eventos: %v", err)
	}
	var again []usage.Event
	for rows.Next() {
		e := usage.Event{Version: usage.EventVersion, APIKeyID: key.ID, LogicalModel: "fast", Provider: "fake", Model: "modelo-fisico",
			PromptTokens: 10, CompletionTokens: 5, CostPicodollars: 4_500_000}
		if err := rows.Scan(&e.ID, &e.CreatedAt, &e.RequestID); err != nil {
			t.Fatalf("lendo eventos: %v", err)
		}
		again = append(again, e)
	}
	rows.Close()
	republisher := queue.NewPublisher(viaProxy)
	defer func() { _ = republisher.Close() }()
	if confirmed, err := republisher.Publish(ctx, again); err != nil || len(confirmed) != 10 {
		t.Fatalf("republicando = (%d, %v), want 10 confirmados", len(confirmed), err)
	}
	conn, err := amqp.Dial(brokerURL)
	if err != nil {
		t.Fatalf("conectando: %v", err)
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("abrindo canal: %v", err)
	}
	waitFor(t, "o worker consumir as reentregas", 30*time.Second, func() bool {
		q, err := ch.QueueDeclarePassive(queue.UsageQueue, true, false, false, false, nil)
		return err == nil && q.Messages == 0
	})
	// O worker pode estar com a última reentrega em mãos: um instante para o ack.
	time.Sleep(500 * time.Millisecond)
	if n := count(t, pool, `SELECT count(*) FROM usage_events`); n != requests {
		t.Errorf("usage_events depois das reentregas = %d, want %d (exatamente uma vez)", n, requests)
	}
	// A tabela não basta: a chave primária já impede a linha duplicada. O que o
	// ON CONFLICT garante é que uma reentrega seja um sucesso, e não uma violação de
	// integridade mandada à dead-letter. Nenhuma mensagem deste teste era inválida.
	dl, err := ch.QueueDeclarePassive(queue.DeadLetterQueue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("lendo a dead-letter: %v", err)
	}
	if dl.Messages != 0 {
		t.Errorf("dead-letter = %d mensagens, want 0: uma reentrega não é uma mensagem inválida", dl.Messages)
	}

	em.Close()
	if out := scrapeLost(t, metrics); out != "" {
		t.Errorf("eventos perdidos: %s", out)
	}
}

// scrapeLost devolve a linha do contador de perdidos, se ela for maior que zero.
func scrapeLost(t *testing.T, m *telemetry.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, "llm_usage_events_lost_total ") && line != "llm_usage_events_lost_total 0" {
			return line
		}
	}
	return ""
}
