// fakeollama fala o protocolo do Ollama com uma latência escolhida, para medir a escala e
// o desligamento no cluster sem o custo de um modelo (ADR 0008). Não vai na imagem de
// produção.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

// Stats são as chamadas recebidas. MaxInFlight mede o freio do lote (ADR 0007).
type Stats struct {
	Total       int `json:"total"`
	InFlight    int `json:"in_flight"`
	MaxInFlight int `json:"max_in_flight"`
}

type server struct {
	latency time.Duration
	mu      sync.Mutex
	stats   Stats
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/chat", s.chat)
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(s.stats)
	})
	// Zera as contagens entre medições. As chamadas em andamento continuam contando.
	mux.HandleFunc("DELETE /stats", func(http.ResponseWriter, *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stats = Stats{InFlight: s.stats.InFlight, MaxInFlight: s.stats.InFlight}
	})
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	return mux
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type response struct {
	Message         message `json:"message"`
	Done            bool    `json:"done"`
	DoneReason      string  `json:"done_reason,omitempty"`
	PromptEvalCount int     `json:"prompt_eval_count,omitempty"`
	EvalCount       int     `json:"eval_count,omitempty"`
}

func (s *server) chat(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Messages []message `json:"messages"`
		Stream   bool      `json:"stream"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Messages) == 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	s.stats.Total++
	s.stats.InFlight++
	s.stats.MaxInFlight = max(s.stats.MaxInFlight, s.stats.InFlight)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.stats.InFlight--
		s.mu.Unlock()
	}()

	select {
	case <-time.After(s.latency):
	case <-r.Context().Done():
		return
	}
	enc := json.NewEncoder(w)
	content := "eco: " + in.Messages[len(in.Messages)-1].Content
	if in.Stream {
		_ = enc.Encode(response{Message: message{Role: "assistant", Content: content}})
		content = ""
	}
	_ = enc.Encode(response{
		Message: message{Role: "assistant", Content: content},
		Done:    true, DoneReason: "stop", PromptEvalCount: 10, EvalCount: 5,
	})
}

func parseLatency(v string) (time.Duration, error) {
	if v == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("FAKE_LATENCY = %q não é uma duração válida", v)
	}
	return d, nil
}

func main() {
	latency, err := parseLatency(os.Getenv("FAKE_LATENCY"))
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Addr: ":11434", Handler: (&server{latency: latency}).handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
