package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/provider/fake"
	"github.com/Felps-LDL/llmux/internal/ratelimit"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/usage"
)

type fakeSink struct {
	mu     sync.Mutex
	events []usage.Event
}

func (s *fakeSink) Emit(e usage.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
}

func newUsageHandler(p provider.Provider, sink api.UsageSink, l api.Limiter) http.Handler {
	r := router.New(map[string][]router.Route{
		"fast": {{Provider: p, Model: "modelo-fisico"}},
	}, time.Second, router.BreakerConfig{Threshold: 100, Cooldown: time.Minute})
	return api.New(api.Options{
		Router:        r,
		Prices:        usage.PriceTable{{Provider: "a", Model: "modelo-fisico"}: {InputPerMillion: 150_000, OutputPerMillion: 600_000}},
		Keys:          keys{testKey: {ID: 7}},
		Limiter:       l,
		DefaultLimits: defaultLimits,
		Cache:         newFakeCache(),
		Usage:         sink,
	}).Handler()
}

// Verifica o evento de uma resposta normal, campo a campo, porque é ele que vira o
// registro de custo no Postgres: um campo trocado (o modelo lógico no lugar do
// físico, a chave errada) não dá erro nenhum e estraga a contabilidade. O custo
// precisa ser o mesmo do cabeçalho, e o request_id o mesmo do log, para ligar o
// registro ao pedido.
func TestRespostaNormalEmiteOEventoDeUso(t *testing.T) {
	sink := &fakeSink{}
	a := fake.New("a", fake.Reply(provider.ChatResponse{Content: "olá", Usage: provider.Usage{PromptTokens: 1000, CompletionTokens: 500}}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model": "fast", "messages": [{"role": "user", "content": "oi"}]}`))
	req.Header.Set("Authorization", "Bearer "+testKey)
	req.Header.Set("X-Request-Id", "req-uso")
	rec := httptest.NewRecorder()

	newUsageHandler(a, sink, nil).ServeHTTP(rec, req)

	if len(sink.events) != 1 {
		t.Fatalf("eventos = %d, want 1", len(sink.events))
	}
	e := sink.events[0]
	want := usage.Event{
		Version: usage.EventVersion, ID: e.ID, CreatedAt: e.CreatedAt, RequestID: "req-uso", APIKeyID: 7,
		LogicalModel: "fast", Provider: "a", Model: "modelo-fisico",
		PromptTokens: 1000, CompletionTokens: 500, CostPicodollars: 450_000_000,
	}
	if e != want {
		t.Errorf("evento = %+v\nwant     %+v", e, want)
	}
	if got := rec.Header().Get("X-Llmux-Cost-Picodollars"); got != "450000000" {
		t.Errorf("custo no cabeçalho = %q, want o mesmo do evento", got)
	}
	if e.ID == "" || e.CreatedAt.IsZero() {
		t.Errorf("evento sem id ou sem hora: %+v", e)
	}
}

// Verifica quando sai evento e quando não. Só uma resposta atendida gera evento: um
// erro do provedor ou um 429 não custaram nada, e um stream interrompido não trouxe
// o uso. O acerto do cache gera, com custo zero, para contar pedidos e a economia.
func TestSoRespostaAtendidaEmiteEvento(t *testing.T) {
	tests := []struct {
		name    string
		steps   []fake.Step
		bodies  []string
		limiter api.Limiter
		want    []struct{ cached bool }
	}{
		{
			name:   "erro do provedor",
			steps:  []fake.Step{fake.Fail(provider.ErrUnavailable)},
			bodies: []string{`{"model": "fast", "messages": [{"role": "user", "content": "oi"}]}`},
		},
		{
			name:    "limite excedido",
			steps:   []fake.Step{fake.Reply(provider.ChatResponse{Content: "olá"})},
			bodies:  []string{`{"model": "fast", "messages": [{"role": "user", "content": "oi"}]}`},
			limiter: &fakeLimiter{decision: ratelimit.Decision{Allowed: false, RetryAfter: time.Second}},
		},
		{
			name:   "stream interrompido",
			steps:  []fake.Step{fake.StreamFailAfter(provider.ErrUnavailable, provider.StreamChunk{Content: "o"})},
			bodies: []string{`{"model": "fast", "stream": true, "messages": [{"role": "user", "content": "oi"}]}`},
		},
		{
			name: "stream completo",
			steps: []fake.Step{fake.StreamReply(
				provider.StreamChunk{Content: "olá", FinishReason: "stop", Usage: &provider.Usage{PromptTokens: 10, CompletionTokens: 20}},
			)},
			bodies: []string{`{"model": "fast", "stream": true, "messages": [{"role": "user", "content": "oi"}]}`},
			want:   []struct{ cached bool }{{false}},
		},
		{
			name:  "acerto do cache",
			steps: []fake.Step{fake.Reply(provider.ChatResponse{Content: "olá", Usage: provider.Usage{PromptTokens: 10, CompletionTokens: 20}})},
			bodies: []string{
				`{"model": "fast", "temperature": 0, "messages": [{"role": "user", "content": "oi"}]}`,
				`{"model": "fast", "temperature": 0, "messages": [{"role": "user", "content": "oi"}]}`,
			},
			want: []struct{ cached bool }{{false}, {true}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &fakeSink{}
			h := newUsageHandler(fake.New("a", tt.steps...), sink, tt.limiter)
			for _, body := range tt.bodies {
				post(t.Context(), t, h, body)
			}

			if len(sink.events) != len(tt.want) {
				t.Fatalf("eventos = %d, want %d", len(sink.events), len(tt.want))
			}
			for i, w := range tt.want {
				e := sink.events[i]
				if e.Cached != w.cached {
					t.Errorf("evento %d: cached = %v, want %v", i, e.Cached, w.cached)
				}
				// O acerto não custou nada, mas o uso é o da resposta guardada.
				if e.Cached && (e.CostPicodollars != 0 || e.PromptTokens != 10) {
					t.Errorf("acerto do cache = %+v, want custo zero com o uso da resposta guardada", e)
				}
				if !e.Cached && (e.CostPicodollars == 0 || e.Model != "modelo-fisico") {
					t.Errorf("evento %d = %+v, want custo e modelo físico", i, e)
				}
			}
		})
	}
}
