package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// LineStore é o que o handler de lote usa do store.
type LineStore interface {
	StartLine(ctx context.Context, batchID string, index int) (store.StartResult, error)
	CloseLine(ctx context.Context, batchID string, index int, r store.LineResult) error
	ReleaseLine(ctx context.Context, batchID string, index, attempt int, counted bool) error
}

// Chatter atende um pedido por um modelo lógico, como o router.
type Chatter interface {
	Chat(ctx context.Context, model string, req provider.ChatRequest) (*router.Result, error)
}

// BatchOptions são as dependências e os limites do handler de lote.
type BatchOptions struct {
	Store   LineStore
	Router  Chatter
	Prices  usage.PriceTable
	Metrics *telemetry.Metrics
	// MaxAttempts é quantas vezes uma linha pode falhar com o provedor indisponível
	// ou sem responder antes de fechar com erro.
	MaxAttempts int
	// SaveTimeout limita a insistência em gravar depois da chamada, e SaveRetry é a
	// espera entre as tentativas.
	SaveTimeout time.Duration
	SaveRetry   time.Duration
}

// BatchHandler processa uma linha de lote.
type BatchHandler func(ctx context.Context, m queue.BatchMessage) error

// NewBatchHandler processa cada linha nas duas transações do ADR 0007: em execução
// antes da chamada, e fechada com o resultado e o uso depois.
func NewBatchHandler(o BatchOptions) BatchHandler {
	return func(ctx context.Context, m queue.BatchMessage) error {
		res, err := o.Store.StartLine(ctx, m.BatchID, m.Line)
		if errors.Is(err, store.ErrBatchNotFound) {
			return queue.Permanent(err)
		}
		if err != nil {
			return err
		}
		if res.Unclosed {
			o.Metrics.PossibleDoubleCharge()
			slog.WarnContext(ctx, "linha encontrada em execução: a chamada anterior pode ter sido cobrada",
				"batch_id", m.BatchID, "line", m.Line)
		}
		if res.Line == nil {
			return nil
		}
		return o.process(ctx, m, *res.Line)
	}
}

func (o BatchOptions) process(ctx context.Context, m queue.BatchMessage, line store.StartedLine) error {
	model, req, err := api.ParseChat(line.Body)
	if err != nil {
		// A criação do lote já validou: só uma mudança de regra entre as duas chega aqui.
		return o.close(ctx, m, store.LineResult{ErrorCode: "invalid_request", ErrorMessage: err.Error()})
	}

	res, err := o.Router.Chat(ctx, model, req)
	if err == nil {
		return o.succeed(ctx, m, line, model, res)
	}

	retry, counted := classify(err)
	slog.WarnContext(ctx, "linha de lote não atendida", "batch_id", m.BatchID, "line", m.Line, "attempt", line.Attempt, "error", err)
	if !retry || (counted && line.Attempt >= o.MaxAttempts) {
		code, message := api.BatchError(err)
		return o.close(ctx, m, store.LineResult{ErrorCode: code, ErrorMessage: message})
	}
	if saveErr := o.save(ctx, func(ctx context.Context) error {
		return o.Store.ReleaseLine(ctx, m.BatchID, m.Line, line.Attempt, counted)
	}); saveErr != nil {
		return saveErr
	}
	// Um erro temporário: o consumidor espera e devolve a mensagem à fila.
	return err
}

func (o BatchOptions) succeed(ctx context.Context, m queue.BatchMessage, line store.StartedLine, model string, res *router.Result) error {
	body, err := api.CompletionBody(model, *res.Response)
	if err != nil {
		return o.close(ctx, m, store.LineResult{ErrorCode: "server_error", ErrorMessage: "não foi possível codificar a resposta"})
	}
	u := res.Response.Usage
	// Como no caminho online: um erro de preço não pode custar a resposta.
	cost, err := o.Prices.Cost(res.Provider, res.Model, u)
	if err != nil {
		slog.ErrorContext(ctx, "calculando custo", "error", err)
		cost = 0
	}
	o.Metrics.ObserveUsage(res.Provider, res.Model, line.APIKeyID, u.PromptTokens, u.CompletionTokens, int64(cost))
	return o.close(ctx, m, store.LineResult{Response: body, Usage: &usage.Event{
		Version: usage.EventVersion,
		// Um id por tentativa: insistir na mesma gravação não duplica, e duas chamadas
		// pagas da mesma linha são dois registros.
		ID:        line.ID + "/" + strconv.Itoa(line.Attempt),
		CreatedAt: time.Now(), RequestID: line.ID, APIKeyID: line.APIKeyID,
		LogicalModel: model, Provider: res.Provider, Model: res.Model,
		PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, CostPicodollars: int64(cost),
	}})
}

func (o BatchOptions) close(ctx context.Context, m queue.BatchMessage, r store.LineResult) error {
	return o.save(ctx, func(ctx context.Context) error { return o.Store.CloseLine(ctx, m.BatchID, m.Line, r) })
}

// save insiste na gravação: a chamada já foi feita, e devolver a mensagem à fila a
// faria de novo. O contexto é próprio porque o do handler pode ter acabado na chamada.
func (o BatchOptions) save(ctx context.Context, write func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), o.SaveTimeout)
	defer cancel()
	for {
		err := write(ctx)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, store.ErrInvalidUsage), errors.Is(err, store.ErrBatchNotFound):
			return queue.Permanent(err)
		}
		slog.WarnContext(ctx, "gravando linha de lote, tentando de novo", "error", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("worker: gravando linha de lote: %w", err)
		case <-time.After(o.SaveRetry):
		}
	}
}

// classify diz se vale tentar a linha de novo e se a falha conta como tentativa. Um
// 429 ou um circuito aberto não contam: uma queda do provedor não pode falhar as
// linhas de um lote que tem 24 h para terminar.
func classify(err error) (retry, counted bool) {
	counted = errors.Is(err, provider.ErrUnavailable) || errors.Is(err, provider.ErrTimeout) ||
		errors.Is(err, context.DeadlineExceeded)
	return counted || errors.Is(err, provider.ErrRateLimited) || errors.Is(err, router.ErrCircuitOpen), counted
}
