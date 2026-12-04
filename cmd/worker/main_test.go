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

// Verifica a escolha da fila. Um valor errado precisa impedir a subida: um worker que
// ignorasse um erro de digitação consumiria as duas filas, e o freio do lote sumiria.
func TestEscolhaDaFila(t *testing.T) {
	for v, want := range map[string]queues{"": {usage: true, batch: true}, "usage": {usage: true}, "batch": {batch: true}} {
		if got, err := parseQueues(v); err != nil || got != want {
			t.Errorf("parseQueues(%q) = (%+v, %v), want %+v", v, got, err, want)
		}
	}
	err := run(t.Context(), func(k string) string {
		return map[string]string{"LLMUX_DATABASE_URL": "postgres://x", "LLMUX_RABBITMQ_URL": "amqp://x", "LLMUX_WORKER_QUEUE": "batches"}[k]
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "LLMUX_WORKER_QUEUE") {
		t.Errorf("valor errado: erro = %v", err)
	}
}

func TestPrazoDaLinhaCobreTodasAsRotas(t *testing.T) {
	cfg := &config.Config{AttemptTimeout: time.Second, Batch: config.Batch{AttemptTimeout: time.Minute}, Models: map[string][]config.Route{"a": make([]config.Route, 1), "b": make([]config.Route, 3)}}
	if got := batchTimeout(cfg); got != 3*time.Minute+10*time.Second {
		t.Errorf("prazo = %v, want 3m10s", got)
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
	done := make(chan error, 1)
	go func() {
		done <- run(t.Context(), func(k string) string {
			return map[string]string{
				"LLMUX_WORKER_QUEUE": "usage", "LLMUX_METRICS_ADDR": adm, "LLMUX_RABBITMQ_URL": "amqp://x",
				"LLMUX_DATABASE_URL": "postgres://x:x@" + db.Addr().String() + "/x?sslmode=disable",
			}[k]
		}, io.Discard)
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
