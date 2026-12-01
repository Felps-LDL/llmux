// Package depth mede o tamanho das filas do caminho de uso a intervalos regulares.
package depth

import (
	"context"
	"log/slog"
	"time"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/telemetry"
)

// OutboxQueue é o nome da contingência na métrica, ao lado das filas do broker.
const OutboxQueue = "usage_outbox"

// Broker devolve o tamanho das filas do RabbitMQ.
type Broker interface {
	Depths() (map[string]int, error)
}

// Outbox devolve o tamanho da contingência.
type Outbox interface {
	OutboxDepth(ctx context.Context) (int, error)
}

// Poll lê as filas a cada interval até o ctx ser cancelado. A leitura fica num laço, e
// não na coleta do Prometheus: uma consulta lenta ao broker não pode travar o
// /metrics inteiro.
func Poll(ctx context.Context, interval time.Duration, broker Broker, outbox Outbox, m *telemetry.Metrics) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		Once(ctx, broker, outbox, m)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Once faz uma leitura. Uma fonte que falha tem a série apagada, e a outra continua:
// com o broker fora, a contingência é justamente a fila que mais importa ver.
func Once(ctx context.Context, broker Broker, outbox Outbox, m *telemetry.Metrics) {
	if depths, err := broker.Depths(); err != nil {
		slog.WarnContext(ctx, "lendo o tamanho das filas do broker", "error", err)
		m.ForgetQueueDepth(queue.UsageQueue)
		m.ForgetQueueDepth(queue.DeadLetterQueue)
	} else {
		for q, n := range depths {
			m.SetQueueDepth(q, n)
		}
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if n, err := outbox.OutboxDepth(readCtx); err != nil {
		slog.WarnContext(ctx, "lendo o tamanho da contingência", "error", err)
		m.ForgetQueueDepth(OutboxQueue)
	} else {
		m.SetQueueDepth(OutboxQueue, n)
	}
}
