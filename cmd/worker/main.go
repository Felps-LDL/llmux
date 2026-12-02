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
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Felps-LDL/llmux/internal/config"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/wiring"
	"github.com/Felps-LDL/llmux/internal/worker"
)

const (
	databaseURLEnv = "LLMUX_DATABASE_URL"
	rabbitMQURLEnv = "LLMUX_RABBITMQ_URL"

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
	cfg, err := wiring.LoadConfig(cmp.Or(getenv("LLMUX_CONFIG"), defaultConfigPath))
	if err != nil {
		return err
	}
	r, err := wiring.BuildRouter(cfg, cfg.Batch.AttemptTimeout, getenv)
	if err != nil {
		return err
	}
	pool, err := store.Open(databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	st := store.New(pool)
	metrics := telemetry.NewMetrics(r.CircuitStates)

	// Uma porta ocupada é um erro na subida, antes de consumir qualquer mensagem.
	ln, err := new(net.ListenConfig).Listen(context.Background(), "tcp", cmp.Or(getenv("LLMUX_METRICS_ADDR"), defaultMetricsAddr))
	if err != nil {
		return fmt.Errorf("abrindo porta de métricas: %w", err)
	}

	// O consumidor se reconecta sozinho: o broker fora na subida não é erro, só
	// atrasa o consumo até ele voltar.
	consumers := []*queue.Consumer{queue.NewConsumer(rabbitMQURL, worker.NewHandler(st), queue.DefaultConsumerOptions())}
	batchOpts := queue.DefaultConsumerOptions()
	batchOpts.Prefetch = 1
	batchOpts.HandlerTimeout = batchTimeout(cfg)
	handler := worker.NewBatchHandler(worker.BatchOptions{
		Store: st, Router: r, Prices: cfg.Prices, Metrics: metrics,
		MaxAttempts: batchMaxAttempts, SaveTimeout: batchSaveTimeout, SaveRetry: batchSaveRetry,
	})
	for range batchConcurrency {
		consumers = append(consumers, queue.NewBatchConsumer(rabbitMQURL, handler, batchOpts))
	}
	slog.Info("worker no ar", "metrics_addr", ln.Addr().String(), "batch_concurrency", batchConcurrency)
	return serve(ctx, ln, metrics.Handler(), func(ctx context.Context) {
		var wg sync.WaitGroup
		for _, c := range consumers {
			wg.Go(func() {
				// Run só termina com o ctx.
				if err := c.Run(ctx); err != nil {
					slog.Error("consumidor", "error", err)
				}
			})
		}
		wg.Go(func() { expireBatches(ctx, st) })
		wg.Wait()
	})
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

// serve roda work até o ctx ser cancelado, com as métricas no ar até o fim: é durante o
// desligamento que uma linha demorada precisa ser vista. Sem as métricas, para tudo: um
// worker que ninguém consegue observar parece saudável.
func serve(ctx context.Context, ln net.Listener, metrics http.Handler, work func(context.Context)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	failed := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if !errors.Is(err, http.ErrServerClosed) {
			failed <- fmt.Errorf("servindo métricas: %w", err)
			cancel()
		}
		close(failed)
	}()
	work(ctx)
	_ = srv.Close()
	return <-failed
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
