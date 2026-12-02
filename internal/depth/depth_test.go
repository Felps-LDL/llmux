package depth_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Felps-LDL/llmux/internal/depth"
	"github.com/Felps-LDL/llmux/internal/telemetry"
)

type fakeBroker struct {
	depths map[string]int
	err    error
}

func (f *fakeBroker) Depths() (map[string]int, error) { return f.depths, f.err }

type fakeOutbox struct {
	n   int
	err error
}

func (f *fakeOutbox) OutboxDepth(context.Context) (int, error) { return f.n, f.err }

func scrape(t *testing.T, m *telemetry.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// Verifica a regra mais importante desta métrica: uma fonte que não pode ser lida
// some, em vez de ficar com o último valor. Um gauge parado em 0 com o broker fora
// diria "fila vazia", e um HPA lendo isso desligaria os workers justamente quando a
// fila cresce. E a outra fonte continua: com o broker fora, a contingência é a fila
// que mais importa ver.
func TestFonteQueFalhaSomeEAOutraContinua(t *testing.T) {
	m := telemetry.NewMetrics(nil)
	broker := &fakeBroker{depths: map[string]int{"llmux.usage": 42, "llmux.usage.dlq": 1, "llmux.batch": 5, "llmux.batch.dlq": 2}}
	outbox := &fakeOutbox{n: 7}

	depth.Once(t.Context(), broker, outbox, m)
	out := scrape(t, m)
	for _, want := range []string{
		`llm_queue_depth{queue="llmux.usage"} 42`,
		`llm_queue_depth{queue="llmux.usage.dlq"} 1`,
		`llm_queue_depth{queue="llmux.batch"} 5`,
		`llm_queue_depth{queue="llmux.batch.dlq"} 2`,
		`llm_queue_depth{queue="usage_outbox"} 7`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("/metrics sem %q", want)
		}
	}

	broker.err = errors.New("broker fora")
	outbox.n = 30
	depth.Once(t.Context(), broker, outbox, m)
	out = scrape(t, m)
	if strings.Contains(out, `queue="llmux.`) {
		t.Errorf("as séries do broker continuam com o broker fora:\n%s", out)
	}
	if !strings.Contains(out, `llm_queue_depth{queue="usage_outbox"} 30`) {
		t.Errorf("a contingência sumiu junto com o broker:\n%s", out)
	}

	outbox.err = errors.New("postgres fora")
	depth.Once(t.Context(), broker, outbox, m)
	if strings.Contains(scrape(t, m), `queue="usage_outbox"`) {
		t.Error("a série da contingência continua com o Postgres fora")
	}
}
