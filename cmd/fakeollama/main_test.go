package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/provider/ollama"
)

var hello = provider.ChatRequest{Model: "m", Messages: []provider.Message{{Role: provider.RoleUser, Content: "oi"}}}

func stats(t *testing.T, s *server) Stats {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stats", nil))
	var out Stats
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Verifica que o falso serve ao adaptador de verdade, com e sem streaming: uma medição
// no cluster contra um falso que o adaptador recusa não mediria nada.
func TestFalsoServeAoAdaptadorDoOllama(t *testing.T) {
	srv := httptest.NewServer((&server{}).handler())
	defer srv.Close()
	c := ollama.New(srv.URL, srv.Client())

	resp, err := c.Chat(t.Context(), hello)
	if err != nil || resp.Content != "eco: oi" || resp.Usage != (provider.Usage{PromptTokens: 10, CompletionTokens: 5}) {
		t.Errorf("Chat = (%+v, %v)", resp, err)
	}

	stream, err := c.ChatStream(t.Context(), hello)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var content string
	var usage *provider.Usage
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		content += chunk.Content
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
	}
	if content != "eco: oi" || usage == nil || usage.CompletionTokens != 5 {
		t.Errorf("stream = (%q, %+v)", content, usage)
	}
}

// Verifica o medidor do critério 7 do ADR 0008: o máximo é o de chamadas simultâneas, e
// não o total, e zerar não perde as que estão em andamento.
func TestMaximoDeChamadasSimultaneas(t *testing.T) {
	s := &server{latency: 300 * time.Millisecond}
	srv := httptest.NewServer(s.handler())
	defer srv.Close()
	c := ollama.New(srv.URL, srv.Client())
	if _, err := c.Chat(t.Context(), hello); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if _, err := c.Chat(t.Context(), hello); err != nil {
				t.Error(err)
			}
		})
	}
	for deadline := time.Now().Add(5 * time.Second); stats(t, s).InFlight != 3; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("as 3 chamadas não ficaram simultâneas")
		}
	}
	s.handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/stats", nil))
	if got := stats(t, s); got != (Stats{InFlight: 3, MaxInFlight: 3}) {
		t.Errorf("depois de zerar = %+v, want 3 em andamento", got)
	}
	wg.Wait()
	if got := stats(t, s); got.InFlight != 0 || got.MaxInFlight != 3 {
		t.Errorf("no fim = %+v, want máximo 3 e nenhuma em andamento", got)
	}
}

func TestLatenciaInvalida(t *testing.T) {
	for _, v := range []string{"2", "-1s", "x"} {
		if _, err := parseLatency(v); err == nil {
			t.Errorf("parseLatency(%q) não falhou", v)
		}
	}
	if d, err := parseLatency("2s"); err != nil || d != 2*time.Second {
		t.Errorf("parseLatency(2s) = (%v, %v)", d, err)
	}
}
