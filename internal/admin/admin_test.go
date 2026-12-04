package admin_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/admin"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

// Verifica que vivo e pronto são perguntas diferentes: durante a subida e o
// desligamento, o processo está vivo e não deve receber tráfego. Se a liveness seguisse
// a readiness, o Kubernetes reiniciaria o pod no meio de uma migration.
func TestVivoEProntoSaoDiferentes(t *testing.T) {
	ln := listen(t)
	base := "http://" + ln.Addr().String()
	ctx, sigterm := context.WithCancel(t.Context())
	s, _ := admin.Start(ctx, ln, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "métricas") }))

	check := func(when string, wantReady int) {
		t.Helper()
		if code, _ := get(t, base+"/healthz"); code != http.StatusOK {
			t.Errorf("%s: healthz = %d, want 200", when, code)
		}
		if code, _ := get(t, base+"/readyz"); code != wantReady {
			t.Errorf("%s: readyz = %d, want %d", when, code, wantReady)
		}
		if _, body := get(t, base+"/metrics"); body != "métricas" {
			t.Errorf("%s: metrics = %q", when, body)
		}
	}
	check("subindo", http.StatusServiceUnavailable)
	s.Ready()
	check("no ar", http.StatusOK)
	sigterm()
	check("desligando", http.StatusServiceUnavailable)

	if err := s.Close(); err != nil {
		t.Errorf("Close = %v, want nil num desligamento normal", err)
	}
}

// Verifica que a porta morta para o processo: ele não pode continuar sem ser observado.
func TestPortaMortaCancelaOContexto(t *testing.T) {
	ln := listen(t)
	_ = ln.Close()
	s, ctx := admin.Start(t.Context(), ln, http.NotFoundHandler())
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("o contexto não foi cancelado")
	}
	if err := s.Close(); err == nil {
		t.Error("Close = nil, want o erro da porta")
	}
}
