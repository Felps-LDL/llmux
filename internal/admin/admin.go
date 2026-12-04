// Package admin serve as métricas e as verificações de saúde, numa porta interna
// separada da API. É a primeira a abrir e a última a fechar: uma migration longa não
// pode parecer um processo morto, e é no desligamento que os últimos contadores importam.
package admin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// Server é a porta administrativa.
type Server struct {
	srv    *http.Server
	ready  atomic.Bool
	failed chan error
}

// Start começa a servir em ln. O contexto devolvido deriva de ctx e também é cancelado
// se a porta falhar: um processo que ninguém consegue observar parece saudável, então
// ele para.
func Start(ctx context.Context, ln net.Listener, metrics http.Handler) (*Server, context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	s := &Server{failed: make(chan error, 1)}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics)
	// Vivo não consulta nada: com o Postgres fora, reiniciar o processo não o conserta e
	// perderia os eventos do buffer (ADR 0008).
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	// Pronto também não consulta as dependências: todas as réplicas dividem o mesmo
	// Postgres e sairiam juntas. ctx cancelado é o SIGTERM.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	s.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		defer close(s.failed)
		defer cancel()
		if err := s.srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			s.failed <- fmt.Errorf("servindo a porta administrativa: %w", err)
		}
	}()
	return s, ctx
}

// Ready diz que a subida terminou.
func (s *Server) Ready() { s.ready.Store(true) }

// Close fecha a porta e devolve a falha dela, se houve.
func (s *Server) Close() error {
	_ = s.srv.Close()
	return <-s.failed
}
