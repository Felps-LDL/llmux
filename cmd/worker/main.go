// O worker consome os eventos de uso da fila e os grava no Postgres. Fica fora do
// processo do gateway para que o caminho crítico do pedido não espere nada disso
// (decisão 6), e para os dois escalarem separados na Fase 5.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
)

const (
	databaseURLEnv = "LLMUX_DATABASE_URL"
	rabbitMQURLEnv = "LLMUX_RABBITMQ_URL"
)

// recorder é o que o handler usa do store, para o teste usar um falso.
type recorder interface {
	RecordUsage(ctx context.Context, e usage.Event) (bool, error)
}

// newHandler grava cada evento uma vez. Um evento repetido é esperado (a entrega é
// pelo menos uma vez) e recebe o ack como qualquer outro: devolvê-lo à fila só o
// faria voltar. Um evento que o banco recusa pelo conteúdo vai para a dead-letter;
// qualquer outra falha é temporária, e a mensagem volta para a fila.
func newHandler(st recorder) queue.Handler {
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

func run(ctx context.Context, getenv func(string) string, stdout io.Writer) error {
	if err := telemetry.SetupLogger(getenv("LLMUX_LOG_LEVEL"), stdout); err != nil {
		return err
	}
	databaseURL, rabbitMQURL := getenv(databaseURLEnv), getenv(rabbitMQURLEnv)
	for name, v := range map[string]string{databaseURLEnv: databaseURL, rabbitMQURLEnv: rabbitMQURL} {
		if v == "" {
			return fmt.Errorf("a variável %s é obrigatória", name)
		}
	}

	pool, err := store.Open(databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	slog.Info("worker no ar")
	// O consumidor se reconecta sozinho: o broker fora na subida não é erro, só
	// atrasa o consumo até ele voltar.
	return queue.NewConsumer(rabbitMQURL, newHandler(store.New(pool)), queue.DefaultConsumerOptions()).Run(ctx)
}

func main() {
	// SIGTERM é o sinal que o Kubernetes envia antes de encerrar um pod.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Getenv, os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "erro: %v\n", err)
		os.Exit(1)
	}
}
