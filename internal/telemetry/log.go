// Package telemetry reúne o que o gateway expõe para ser operado: logs, métricas e
// tracing.
package telemetry

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

type requestIDKey struct{}

// WithRequestID guarda o id do pedido no contexto. O contexto já passa por todas as
// camadas, então nenhuma função precisa receber o id, nem um logger, como parâmetro.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestID devolve o id guardado por WithRequestID, ou "" fora de um pedido.
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// contextHandler põe o request_id do contexto em toda linha de log. Só funciona com
// as funções que recebem o contexto (slog.InfoContext e afins); por isso o código do
// gateway usa sempre essas.
type contextHandler struct {
	slog.Handler
}

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if id := RequestID(ctx); id != "" {
		r.AddAttrs(slog.String("request_id", id))
	}
	// O trace_id é a ponte entre o log e o trace: de uma linha de erro se chega ao
	// cronograma do pedido no Jaeger, e do cronograma às linhas.
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

// WithAttrs e WithGroup precisam devolver um contextHandler: herdados do Handler
// embutido, devolveriam o handler interno, e um logger.With(...) perderia o
// request_id sem nenhum erro.
func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return contextHandler{h.Handler.WithAttrs(attrs)}
}

func (h contextHandler) WithGroup(name string) slog.Handler {
	return contextHandler{h.Handler.WithGroup(name)}
}

// NewLogger cria o logger do gateway: JSON, uma linha por evento, para um coletor
// (Loki, CloudWatch, o docker logs) conseguir filtrar por campo sem expressão
// regular.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(contextHandler{slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})})
}

// SetupLogger troca o logger padrão do processo pelo JSON de NewLogger. É o padrão, e
// não um logger passado de função em função, porque o request_id viaja no contexto:
// qualquer camada chama slog.InfoContext e a linha sai com o id. level vazio é Info.
func SetupLogger(level string, w io.Writer) error {
	var l slog.Level
	if level != "" {
		if err := l.UnmarshalText([]byte(level)); err != nil {
			return fmt.Errorf("LLMUX_LOG_LEVEL inválido (use debug, info, warn ou error): %w", err)
		}
	}
	slog.SetDefault(NewLogger(w, l))
	return nil
}
