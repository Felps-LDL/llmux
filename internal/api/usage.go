package api

import (
	"context"
	"time"

	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// UsageSink recebe os eventos de uso. É o que a API usa do emissor, pelo mesmo
// motivo de KeyLookup: os testes usam um falso, sem broker.
type UsageSink interface {
	Emit(e usage.Event)
}

// emitUsage registra uma resposta atendida. Só respostas de sucesso geram evento: um
// erro do provedor ou um 429 não custaram nada, e um stream interrompido não trouxe o
// uso (ver o backlog). O acerto do cache gera, com custo zero, para dar para contar
// os pedidos por chave e quanto o cache economizou.
func (s *Server) emitUsage(ctx context.Context, logicalModel, providerName, model string, u provider.Usage, cost int64, cached bool) {
	if s.usage == nil {
		return
	}
	s.usage.Emit(usage.Event{
		Version:          usage.EventVersion,
		ID:               usage.NewEventID(),
		CreatedAt:        time.Now().UTC(),
		RequestID:        telemetry.RequestID(ctx),
		APIKeyID:         keyFrom(ctx).ID,
		LogicalModel:     logicalModel,
		Provider:         providerName,
		Model:            model,
		PromptTokens:     u.PromptTokens,
		CompletionTokens: u.CompletionTokens,
		CostPicodollars:  cost,
		Cached:           cached,
	})
}
