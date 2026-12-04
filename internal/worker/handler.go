// Package worker tem a lógica do worker de uso, fora do package main para o teste de
// aceitação do ADR 0006 usar o mesmo handler que o binário.
package worker

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// Recorder é o que o handler usa do store, para o teste usar um falso.
type Recorder interface {
	RecordUsage(ctx context.Context, e usage.Event) (bool, error)
}

// NewHandler grava cada evento uma vez. Um evento repetido é esperado (a entrega é
// pelo menos uma vez) e recebe o ack como qualquer outro: devolvê-lo à fila só o
// faria voltar. Um evento que o banco recusa pelo conteúdo vai para a dead-letter;
// qualquer outra falha é temporária, e a mensagem volta para a fila.
func NewHandler(st Recorder) queue.Handler {
	return func(ctx context.Context, e usage.Event) error {
		isNew, err := st.RecordUsage(ctx, e)
		switch {
		case errors.Is(err, store.ErrInvalidUsage):
			return queue.Permanent(err)
		case err != nil:
			return err
		case !isNew:
			slog.InfoContext(ctx, "evento repetido, ignorado", "event_id", e.ID)
		}
		return nil
	}
}
