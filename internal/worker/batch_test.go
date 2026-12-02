package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/provider/fake"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
	"github.com/Felps-LDL/llmux/internal/worker"
)

// fakeLines registra a ordem das operações, que é o que o ADR 0007 decide.
type fakeLines struct {
	start    store.StartResult
	startErr error
	// saveErrs são os erros das próximas gravações, em ordem.
	saveErrs []error
	ops      []string
	closed   store.LineResult
}

func (f *fakeLines) StartLine(context.Context, string, int) (store.StartResult, error) {
	f.ops = append(f.ops, "start")
	return f.start, f.startErr
}

func (f *fakeLines) save(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if len(f.saveErrs) == 0 {
		return nil
	}
	err := f.saveErrs[0]
	f.saveErrs = f.saveErrs[1:]
	return err
}

func (f *fakeLines) CloseLine(ctx context.Context, _ string, _ int, r store.LineResult) error {
	f.ops, f.closed = append(f.ops, "close"), r
	return f.save(ctx)
}

func (f *fakeLines) ReleaseLine(ctx context.Context, _ string, _, attempt int, counted bool) error {
	f.ops = append(f.ops, fmt.Sprintf("release %d %v", attempt, counted))
	return f.save(ctx)
}

type chatFunc func(ctx context.Context, model string, req provider.ChatRequest) (*router.Result, error)

func (f chatFunc) Chat(ctx context.Context, model string, req provider.ChatRequest) (*router.Result, error) {
	return f(ctx, model, req)
}

func lineAt(attempt int) store.StartResult {
	return store.StartResult{Line: &store.StartedLine{ID: "batch_req_1", CustomID: "a", APIKeyID: 7, Attempt: attempt,
		Body: []byte(`{"model":"fast","max_tokens":5,"messages":[{"role":"user","content":"oi"}]}`)}}
}

func handle(ctx context.Context, lines *fakeLines, c worker.Chatter, m *telemetry.Metrics) error {
	return worker.NewBatchHandler(worker.BatchOptions{
		Store: lines, Router: c, Metrics: m, MaxAttempts: 3, SaveTimeout: 200 * time.Millisecond, SaveRetry: time.Millisecond,
		Prices: usage.PriceTable{{Provider: "fake", Model: "fisico"}: {InputPerMillion: 150_000, OutputPerMillion: 600_000}},
	})(ctx, queue.BatchMessage{Version: queue.BatchMessageVersion, BatchID: "batch_1"})
}

func newRouter(p provider.Provider) *router.Router {
	return router.New(map[string][]router.Route{"fast": {{Provider: p, Model: "fisico"}}}, time.Second,
		router.BreakerConfig{Threshold: 1, Cooldown: time.Hour})
}

// Verifica o caminho normal, campo a campo: o pedido que chega ao provedor, a resposta
// no formato da OpenAI e o uso, com o preço do modelo físico e um id por tentativa.
func TestLinhaAtendidaFechaComRespostaEUso(t *testing.T) {
	p := fake.New("fake", fake.Reply(provider.ChatResponse{Content: "olá", FinishReason: "stop", Usage: provider.Usage{PromptTokens: 10, CompletionTokens: 5}}))
	lines := &fakeLines{start: lineAt(2)}
	if err := handle(t.Context(), lines, newRouter(p), nil); err != nil {
		t.Fatalf("erro = %v", err)
	}
	if got := fmt.Sprint(lines.ops); got != "[start close]" {
		t.Errorf("operações = %s", got)
	}
	if calls := p.Calls(); len(calls) != 1 || calls[0].Model != "fisico" || calls[0].MaxTokens != 5 {
		t.Errorf("chamadas = %+v", calls)
	}
	var body struct {
		Object, Model string
		Choices       []struct{ Message struct{ Content string } }
	}
	if err := json.Unmarshal(lines.closed.Response, &body); err != nil || body.Object != "chat.completion" || body.Model != "fast" || len(body.Choices) != 1 || body.Choices[0].Message.Content != "olá" {
		t.Errorf("resposta = (%s, %v)", lines.closed.Response, err)
	}
	e := lines.closed.Usage
	if e == nil {
		t.Fatal("sem uso")
	}
	want := usage.Event{Version: usage.EventVersion, ID: "batch_req_1/2", CreatedAt: e.CreatedAt, RequestID: "batch_req_1", APIKeyID: 7,
		LogicalModel: "fast", Provider: "fake", Model: "fisico", PromptTokens: 10, CompletionTokens: 5, CostPicodollars: 4_500_000}
	if *e != want {
		t.Errorf("uso = %+v, want %+v", *e, want)
	}
}

// Verifica a decisão para cada tipo de falha. Uma falha que não é da linha devolve sem
// contar; uma do provedor conta até o limite; uma recusa fecha na hora. Só as que
// devolvem retornam erro, para o consumidor esperar e repetir.
func TestFalhaDaChamada(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		attempt  int
		wantOps  string
		wantCode string
	}{
		{"indisponível", provider.ErrUnavailable, 1, "[start release 1 true]", ""},
		{"timeout", provider.ErrTimeout, 2, "[start release 2 true]", ""},
		{"indisponível na última", provider.ErrUnavailable, 3, "[start close]", "provider_unavailable"},
		{"timeout na última", provider.ErrTimeout, 3, "[start close]", "provider_timeout"},
		{"429 não conta nem na última", provider.ErrRateLimited, 3, "[start release 3 false]", ""},
		{"circuito aberto não conta", router.ErrCircuitOpen, 3, "[start release 3 false]", ""},
		// Uma rota nem foi tentada, mas a outra foi e falhou: conta.
		{"circuito aberto e indisponível", errors.Join(router.ErrCircuitOpen, provider.ErrUnavailable), 3, "[start close]", "provider_unavailable"},
		{"recusa do provedor", errors.New("status 400: segredo"), 1, "[start close]", "provider_rejected"},
		{"modelo desconhecido", router.ErrUnknownModel, 1, "[start close]", "model_not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lines := &fakeLines{start: lineAt(tt.attempt)}
			err := handle(t.Context(), lines, chatFunc(func(context.Context, string, provider.ChatRequest) (*router.Result, error) { return nil, tt.err }), nil)
			if got := fmt.Sprint(lines.ops); got != tt.wantOps || lines.closed.ErrorCode != tt.wantCode {
				t.Errorf("operações = %s, código = %q; want %s, %q", got, lines.closed.ErrorCode, tt.wantOps, tt.wantCode)
			}
			if released := strings.Contains(tt.wantOps, "release"); (err != nil) != released || queue.IsPermanent(err) {
				t.Errorf("erro = %v, want temporário só se a linha foi devolvida", err)
			}
			if strings.Contains(lines.closed.ErrorMessage, "segredo") || lines.closed.Usage != nil {
				t.Errorf("fechamento = %+v", lines.closed)
			}
		})
	}
}

// Verifica que um soluço do Postgres depois da chamada não a repete: devolver a
// mensagem à fila pagaria de novo.
func TestGravacaoInsisteSemRepetirAChamada(t *testing.T) {
	p := fake.New("fake", fake.Reply(provider.ChatResponse{Content: "olá"}))
	lines := &fakeLines{start: lineAt(1), saveErrs: []error{errors.New("banco fora"), errors.New("banco fora")}}
	if err := handle(t.Context(), lines, newRouter(p), nil); err != nil {
		t.Fatalf("erro = %v", err)
	}
	if got := fmt.Sprint(lines.ops); got != "[start close close close]" || len(p.Calls()) != 1 {
		t.Errorf("operações = %s, chamadas = %d; want três gravações e uma chamada", got, len(p.Calls()))
	}
}

func TestGravacaoQueNuncaEntra(t *testing.T) {
	reply := chatFunc(func(context.Context, string, provider.ChatRequest) (*router.Result, error) {
		return &router.Result{Provider: "fake", Model: "fisico", Response: &provider.ChatResponse{}}, nil
	})
	lines := &fakeLines{start: lineAt(1), saveErrs: []error{store.ErrInvalidUsage}}
	if err := handle(t.Context(), lines, reply, nil); !queue.IsPermanent(err) || fmt.Sprint(lines.ops) != "[start close]" {
		t.Errorf("uso inválido: erro = %v, operações = %v; want permanente sem insistir", err, lines.ops)
	}
	forever := make([]error, 10000)
	for i := range forever {
		forever[i] = errors.New("banco fora")
	}
	lines = &fakeLines{start: lineAt(1), saveErrs: forever}
	if err := handle(t.Context(), lines, reply, nil); err == nil || queue.IsPermanent(err) {
		t.Errorf("banco fora de vez: erro = %v, want temporário", err)
	}
}

// Verifica que a gravação não usa o prazo do handler: ele pode ter acabado justamente
// na chamada, que já foi paga.
func TestGravaMesmoComOPrazoDoHandlerEsgotado(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	lines := &fakeLines{start: lineAt(1)}
	err := handle(ctx, lines, chatFunc(func(context.Context, string, provider.ChatRequest) (*router.Result, error) {
		cancel()
		return &router.Result{Provider: "fake", Model: "fisico", Response: &provider.ChatResponse{}}, nil
	}), nil)
	if err != nil || fmt.Sprint(lines.ops) != "[start close]" {
		t.Errorf("erro = %v, operações = %v", err, lines.ops)
	}
}

// Verifica o que acontece sem chamar o provedor, e que o contador de cobrança dupla só
// sobe com o rastro.
func TestLinhaQueNaoChamaOProvedor(t *testing.T) {
	tests := []struct {
		name          string
		start         store.StartResult
		err           error
		wantErr       bool
		wantPermanent bool
		wantCounter   string
	}{
		{name: "nada a fazer", wantCounter: "0"},
		{name: "órfã de um lote cancelado", start: store.StartResult{Unclosed: true}, wantCounter: "1"},
		{name: "lote inexistente", err: store.ErrBatchNotFound, wantErr: true, wantPermanent: true, wantCounter: "0"},
		{name: "banco fora", err: errors.New("x"), wantErr: true, wantCounter: "0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := telemetry.NewMetrics(nil)
			lines := &fakeLines{start: tt.start, startErr: tt.err}
			err := handle(t.Context(), lines, chatFunc(func(context.Context, string, provider.ChatRequest) (*router.Result, error) {
				t.Error("chamou o provedor")
				return nil, errors.New("x")
			}), m)
			if (err != nil) != tt.wantErr || queue.IsPermanent(err) != tt.wantPermanent {
				t.Errorf("erro = %v", err)
			}
			rec := httptest.NewRecorder()
			m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			if want := "llm_batch_possible_double_charges_total " + tt.wantCounter + "\n"; !strings.Contains(rec.Body.String(), want) {
				t.Errorf("/metrics sem %q", want)
			}
		})
	}
}
