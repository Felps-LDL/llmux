package wiring

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Felps-LDL/llmux/internal/config"
)

// Verifica a regra da chave: com um provedor pago na config, o gateway só sobe se
// a chave dele estiver no ambiente. O caso só com o Ollama importa tanto quanto:
// ninguém pode ser obrigado a definir uma chave que nunca vai usar. O caso da
// chave trocada prova que cada provedor lê a própria variável.
func TestBuildRouterExigeChaveSoDeQuemUsa(t *testing.T) {
	tests := []struct {
		name      string
		providers string
		env       map[string]string
		wantErr   bool
		// O erro precisa dizer o que falta; senão o operador procura no código.
		errMentions string
	}{
		{name: "openai sem chave", providers: `"openai": {"base_url": "http://x/v1"}`, wantErr: true, errMentions: "OPENAI_API_KEY"},
		{name: "openai com chave", providers: `"openai": {"base_url": "http://x/v1"}`, env: map[string]string{"OPENAI_API_KEY": "k"}},
		{name: "anthropic sem chave", providers: `"anthropic": {"base_url": "http://x"}`, wantErr: true, errMentions: "ANTHROPIC_API_KEY"},
		{name: "anthropic com chave", providers: `"anthropic": {"base_url": "http://x"}`, env: map[string]string{"ANTHROPIC_API_KEY": "k"}},
		{name: "anthropic com a chave da openai", providers: `"anthropic": {"base_url": "http://x"}`, env: map[string]string{"OPENAI_API_KEY": "k"}, wantErr: true, errMentions: "ANTHROPIC_API_KEY"},
		{name: "só ollama, sem chave", providers: `"ollama": {"base_url": "http://x"}`},
		{name: "provedor desconhecido", providers: `"azure": {"base_url": "http://x"}`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name := strings.Split(tt.providers, `"`)[1]
			cfg, err := config.Load(strings.NewReader(`{
				"attempt_timeout": "30s",
				"breaker": {"threshold": 5, "cooldown": "1m"},
	"rate_limit": {"requests_per_minute": 60, "tokens_per_minute": 100000},
	"batch": {"lines_per_day": 5000, "max_tokens_per_line": 1024, "attempt_timeout": "5m"},
	"cache": {"ttl": "1h"},
				"providers": {` + tt.providers + `},
				"models": {"fast": [{"provider": "` + name + `", "model": "m"}]},
				"prices": [{"provider": "` + name + `", "model": "m", "input_per_million": 0, "output_per_million": 0}]
			}`))
			if err != nil {
				t.Fatalf("config: %v", err)
			}

			_, err = BuildRouter(cfg, cfg.AttemptTimeout, func(k string) string { return tt.env[k] })
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Fatalf("erro = %v, want erro: %v", err, tt.wantErr)
			}
			if err != nil && !strings.Contains(err.Error(), tt.errMentions) {
				t.Errorf("erro = %q, deveria citar %q", err, tt.errMentions)
			}
		})
	}
}

// Verifica o cliente dos adaptadores: cada chamada a um provedor vira um span do
// nosso lado, filho da tentativa, mas o traceparent não sai. Os provedores são
// terceiros: o id do nosso trace não serve para eles e revela ids internos.
func TestClienteDosProvedoresMedeSemPropagarOTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	// O propagador global lê e escreve traceparent, como no gateway de verdade: o
	// teste prova que o cliente ignora o global, e não que o global está vazio.
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetTextMapPropagator(prevProp) })

	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Traceparent")
	}))
	defer srv.Close()

	ctx, parent := tp.Tracer("teste").Start(t.Context(), "router.attempt")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, nil)
	if err != nil {
		t.Fatalf("montando o pedido: %v", err)
	}
	resp, err := newProviderClient().Do(req)
	if err != nil {
		t.Fatalf("chamando o provedor: %v", err)
	}
	_ = resp.Body.Close()
	parent.End()

	if got != "" {
		t.Errorf("o provedor recebeu traceparent %q, want nenhum", got)
	}
	var client sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Parent().SpanID() == parent.SpanContext().SpanID() {
			client = s
		}
	}
	if client == nil {
		t.Error("sem o span da chamada HTTP, filho da tentativa")
	}
}
