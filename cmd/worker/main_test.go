package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/config"
)

func TestRunNaoSobeSemAsVariaveis(t *testing.T) {
	for _, tt := range []struct {
		env  map[string]string
		want string
	}{
		{env: map[string]string{"LLMUX_RABBITMQ_URL": "amqp://x"}, want: "LLMUX_DATABASE_URL"},
		{env: map[string]string{"LLMUX_DATABASE_URL": "postgres://x"}, want: "LLMUX_RABBITMQ_URL"},
	} {
		err := run(t.Context(), func(k string) string { return tt.env[k] }, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("erro = %v, want um erro citando %s", err, tt.want)
		}
	}
}

// Verifica a regra do worker observável: sem a porta de métricas, ele para de consumir
// e devolve o erro; e num desligamento normal, espera o trabalho e não devolve nada.
func TestServe(t *testing.T) {
	listen := func() net.Listener {
		t.Helper()
		ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	wait := func(ctx context.Context) {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("o trabalho não foi interrompido")
		}
	}

	broken := listen()
	_ = broken.Close()
	if err := serve(t.Context(), broken, http.NotFoundHandler(), wait); err == nil {
		t.Error("porta morta: erro = nil")
	}

	ctx, cancel := context.WithCancel(t.Context())
	finished := false
	err := serve(ctx, listen(), http.NotFoundHandler(), func(ctx context.Context) {
		cancel()
		wait(ctx)
		finished = true
	})
	if err != nil || !finished {
		t.Errorf("desligamento normal: erro = %v, trabalho terminado = %v", err, finished)
	}
}

func TestPrazoDaLinhaCobreTodasAsRotas(t *testing.T) {
	cfg := &config.Config{AttemptTimeout: time.Second, Batch: config.Batch{AttemptTimeout: time.Minute}, Models: map[string][]config.Route{"a": make([]config.Route, 1), "b": make([]config.Route, 3)}}
	if got := batchTimeout(cfg); got != 3*time.Minute+10*time.Second {
		t.Errorf("prazo = %v, want 3m10s", got)
	}
}
