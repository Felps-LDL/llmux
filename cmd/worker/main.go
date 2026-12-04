// O worker grava no Postgres os eventos de uso da fila e processa as linhas dos lotes. Fica fora do
// processo do gateway para que o caminho crítico do pedido não espere nada disso
// (decisão 6), e para os dois escalarem separados na Fase 5.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Felps-LDL/llmux/internal/admin"
	"github.com/Felps-LDL/llmux/internal/config"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/wiring"
	"github.com/Felps-LDL/llmux/internal/worker"
)

const (
	databaseURLEnv = "LLMUX_DATABASE_URL"
	rabbitMQURLEnv = "LLMUX_RABBITMQ_URL"
	queuesEnv      = "LLMUX_WORKER_QUEUE"

	defaultConfigPath = "config.json"
	// Diferente da porta do gateway, para os dois rodarem na mesma máquina.
	defaultMetricsAddr = ":2113"

	// batchConcurrency é quantas chamadas de lote este worker faz ao mesmo tempo, o
	// freio do ADR 0007. São consumidores com prefetch 1, e não um com prefetch 4: o
	// consumidor processa uma mensagem por vez, e as outras só ficariam presas nele.
	batchConcurrency = 4
	batchMaxAttempts = 5
	batchSaveTimeout = 30 * time.Second
	batchSaveRetry   = time.Second

	// expireInterval é a busca dos lotes vencidos. Numa janela de 24 h, um minuto a
	// mais não faz diferença.
	expireInterval = time.Minute
)

// queues diz quais filas este processo consome. Separá-las deixa a de uso escalar sem
// multiplicar as chamadas de lote (ADR 0008).
type queues struct{ usage, batch bool }

func parseQueues(v string) (queues, error) {
	switch v {
	case "":
		return queues{usage: true, batch: true}, nil
	case "usage":
		return queues{usage: true}, nil
	case "batch":
		return queues{batch: true}, nil
	}
	return queues{}, fmt.Errorf("%s = %q: use usage, batch ou vazio para as duas", queuesEnv, v)
}

func run(ctx context.Context, getenv func(string) string, stdout io.Writer) (err error) {
	if err := telemetry.SetupLogger(getenv("LLMUX_LOG_LEVEL"), stdout); err != nil {
		return err
	}
	databaseURL, rabbitMQURL := getenv(databaseURLEnv), getenv(rabbitMQURLEnv)
	for name, v := range map[string]string{databaseURLEnv: databaseURL, rabbitMQURLEnv: rabbitMQURL} {
		if v == "" {
			return fmt.Errorf("a variável %s é obrigatória", name)
		}
	}
	q, err := parseQueues(getenv(queuesEnv))
	if err != nil {
		return err
	}

	// Só o lote chama provedores: o worker de uso sobe sem config e sem as chaves deles.
	var cfg *config.Config
	var r *router.Router
	circuits := func() map[string]int { return nil }
	if q.batch {
		if cfg, err = wiring.LoadConfig(cmp.Or(getenv("LLMUX_CONFIG"), defaultConfigPath)); err != nil {
			return err
		}
		if r, err = wiring.BuildRouter(cfg, cfg.Batch.AttemptTimeout, getenv); err != nil {
			return err
		}
		circuits = r.CircuitStates
	}
	metrics := telemetry.NewMetrics(circuits)

	// Antes do banco, e a última a fechar (ver o pacote admin).
	ln, err := new(net.ListenConfig).Listen(context.Background(), "tcp", cmp.Or(getenv("LLMUX_METRICS_ADDR"), defaultMetricsAddr))
	if err != nil {
		return fmt.Errorf("abrindo porta administrativa: %w", err)
	}
	adm, ctx := admin.Start(ctx, ln, metrics.Handler())
	defer func() { err = errors.Join(err, adm.Close()) }()

	pool, err := store.Open(databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	st := store.New(pool)

	// O consumidor se reconecta sozinho: o broker fora na subida não é erro, só
	// atrasa o consumo até ele voltar.
	var consumers []*queue.Consumer
	if q.usage {
		consumers = append(consumers, queue.NewConsumer(rabbitMQURL, worker.NewHandler(st), queue.DefaultConsumerOptions()))
	}
	var wg sync.WaitGroup
	if q.batch {
		opts := queue.DefaultConsumerOptions()
		opts.HandlerTimeout = batchTimeout(cfg)
		handler := worker.NewBatchHandler(worker.BatchOptions{
			Store: st, Router: r, Prices: cfg.Prices, Metrics: metrics,
			MaxAttempts: batchMaxAttempts, SaveTimeout: batchSaveTimeout, SaveRetry: batchSaveRetry,
		})
		for range batchConcurrency {
			consumers = append(consumers, queue.NewBatchConsumer(rabbitMQURL, handler, opts))
		}
		wg.Go(func() { expireBatches(ctx, st) })
	}
	for _, c := range consumers {
		wg.Go(func() {
			// Run só termina com o ctx.
			if err := c.Run(ctx); err != nil {
				slog.Error("consumidor", "error", err)
			}
		})
	}
	slog.Info("worker no ar", "metrics_addr", ln.Addr().String(), "usage", q.usage, "batch", q.batch)
	adm.Ready()
	wg.Wait()
	return nil
}

// batchTimeout é o prazo de uma linha: todas as rotas do modelo com mais rotas, cada
// uma até o limite da tentativa.
func batchTimeout(cfg *config.Config) time.Duration {
	routes := 1
	for _, m := range cfg.Models {
		routes = max(routes, len(m))
	}
	return time.Duration(routes)*cfg.Batch.AttemptTimeout + 10*time.Second
}

func expireBatches(ctx context.Context, st *store.Store) {
	ticker := time.NewTicker(expireInterval)
	defer ticker.Stop()
	for {
		n, err := st.ExpireBatches(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Warn("expirando lotes", "error", err)
		case n > 0:
			slog.Info("lotes expirados", "n", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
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
