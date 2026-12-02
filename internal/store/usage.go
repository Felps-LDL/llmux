package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Felps-LDL/llmux/internal/usage"
)

// ErrInvalidUsage indica um evento que o banco recusa pelo conteúdo, como uma chave de
// API inexistente ou tokens negativos. Tentar de novo nunca vai dar certo: o worker o
// manda para a dead-letter, e não o confunde com o banco fora do ar.
var ErrInvalidUsage = errors.New("store: evento de uso inválido")

// RecordUsage grava um evento de uso e diz se ele era novo. Um evento repetido é
// esperado: a entrega é pelo menos uma vez (ADR 0006), e o worker pode receber a
// mesma mensagem de novo depois de gravar e morrer antes do ack. O ON CONFLICT
// absorve a repetição, e o false deixa o worker contá-la.
func (s *Store) RecordUsage(ctx context.Context, e usage.Event) (bool, error) {
	return insertUsage(ctx, s.pool, e)
}

// execer é o pool ou uma transação: o uso de um lote é gravado na mesma transação que
// o resultado da linha.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func insertUsage(ctx context.Context, db execer, e usage.Event) (bool, error) {
	tag, err := db.Exec(ctx, `
		INSERT INTO usage_events (event_id, created_at, request_id, api_key_id, logical_model,
			provider, model, prompt_tokens, completion_tokens, cost_picodollars, cached)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (event_id) DO NOTHING`,
		e.ID, e.CreatedAt, e.RequestID, e.APIKeyID, e.LogicalModel,
		e.Provider, e.Model, e.PromptTokens, e.CompletionTokens, e.CostPicodollars, e.Cached)
	if err != nil {
		// A classe 23 do SQLSTATE são as violações de integridade: chave estrangeira,
		// CHECK, NOT NULL. Todas dizem "este dado nunca vai entrar".
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && len(pgErr.Code) == 5 && pgErr.Code[:2] == "23" {
			return false, fmt.Errorf("%w: %w", ErrInvalidUsage, err)
		}
		return false, fmt.Errorf("store: gravando uso: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// SpillUsage grava eventos na contingência, num INSERT só: ela é usada com o broker
// fora do ar ou no fim do desligamento, quando o tempo é curto. Um evento já
// derramado não ganha uma segunda linha.
func (s *Store) SpillUsage(ctx context.Context, events []usage.Event) error {
	if len(events) == 0 {
		return nil
	}
	ids := make([]string, len(events))
	payloads := make([]string, len(events))
	for i, e := range events {
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("store: codificando evento: %w", err)
		}
		ids[i], payloads[i] = e.ID, string(data)
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO usage_outbox (event_id, payload)
		SELECT id, payload::jsonb FROM unnest($1::text[], $2::text[]) AS t(id, payload)
		ON CONFLICT (event_id) DO NOTHING`, ids, payloads)
	if err != nil {
		return fmt.Errorf("store: derramando eventos: %w", err)
	}
	return nil
}

// OutboxDepth conta os eventos na contingência. Uma contingência que não esvazia com
// o broker de volta é o sinal de que a drenagem parou.
func (s *Store) OutboxDepth(ctx context.Context) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM usage_outbox`).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: contando a contingência: %w", err)
	}
	return n, nil
}

// PublishFunc publica eventos e devolve os ids que o broker confirmou. Pode confirmar
// só uma parte e devolver um erro junto.
type PublishFunc func(ctx context.Context, events []usage.Event) (confirmed []string, err error)

// DrainUsage tira até limit eventos da contingência e os publica. Tudo acontece numa
// transação: as linhas ficam travadas enquanto publish espera as confirmações, e só
// as confirmadas são apagadas. Um evento sem confirmação continua na tabela para a
// próxima drenagem; publicado duas vezes, ele é absorvido pelo worker.
//
// SKIP LOCKED faz várias réplicas drenarem ao mesmo tempo sem pegar a mesma linha e
// sem uma esperar a outra: cada uma pula as linhas travadas e pega as seguintes.
func (s *Store) DrainUsage(ctx context.Context, limit int, publish PublishFunc) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: drenando: %w", err)
	}
	// Sem efeito depois do Commit; desfaz tudo se a função sair antes dele.
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT payload FROM usage_outbox ORDER BY spilled_at LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, fmt.Errorf("store: lendo a contingência: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usage.Event, error) {
		var data []byte
		if err := row.Scan(&data); err != nil {
			return usage.Event{}, err
		}
		var e usage.Event
		err := json.Unmarshal(data, &e)
		return e, err
	})
	if err != nil {
		return 0, fmt.Errorf("store: lendo a contingência: %w", err)
	}
	if len(events) == 0 {
		return 0, nil
	}

	confirmed, publishErr := publish(ctx, events)
	if len(confirmed) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM usage_outbox WHERE event_id = ANY($1)`, confirmed); err != nil {
			return 0, fmt.Errorf("store: apagando os drenados: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: drenando: %w", err)
	}
	if publishErr != nil {
		return len(confirmed), fmt.Errorf("store: publicando a contingência: %w", publishErr)
	}
	return len(confirmed), nil
}
