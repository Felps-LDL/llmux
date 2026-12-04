package worker_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/usage"
	"github.com/Felps-LDL/llmux/internal/worker"
)

type fakeRecorder struct {
	isNew bool
	err   error
}

func (f fakeRecorder) RecordUsage(context.Context, usage.Event) (bool, error) {
	return f.isNew, f.err
}

// Verifica a ponte entre o store e as regras do consumidor: o handler é o único lugar
// que traduz o erro do banco na decisão da fila. Se ErrInvalidUsage não virasse
// permanente, uma chave inexistente voltaria para a fila para sempre; se uma queda do
// banco virasse permanente, eventos bons iriam para a dead-letter.
func TestHandlerTraduzOErroDoStoreNaDecisaoDaFila(t *testing.T) {
	tests := []struct {
		name          string
		rec           fakeRecorder
		wantErr       bool
		wantPermanent bool
	}{
		{name: "evento novo", rec: fakeRecorder{isNew: true}},
		// Repetido é esperado: recebe o ack, senão voltaria para a fila.
		{name: "evento repetido", rec: fakeRecorder{isNew: false}},
		{name: "evento inválido", rec: fakeRecorder{err: fmt.Errorf("x: %w", store.ErrInvalidUsage)}, wantErr: true, wantPermanent: true},
		{name: "banco fora", rec: fakeRecorder{err: errors.New("conexão recusada")}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := worker.NewHandler(tt.rec)(t.Context(), usage.Event{ID: "e1"})
			if (err != nil) != tt.wantErr || queue.IsPermanent(err) != tt.wantPermanent {
				t.Errorf("erro = %v (permanente %v), want erro %v e permanente %v", err, queue.IsPermanent(err), tt.wantErr, tt.wantPermanent)
			}
		})
	}
}
