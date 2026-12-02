package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Felps-LDL/llmux/internal/usage"
)

// Toda operação daqui trava o lote antes das linhas, com a mesma trava. A ordem única
// evita deadlock, e a trava faz o estado do lote e o das linhas mudarem juntos: o
// cancelamento vê toda linha que começou, e o último fechamento vê todos os outros.

// StartedLine é uma linha que passou a em execução.
type StartedLine struct {
	ID       string
	CustomID string
	Body     []byte
	APIKeyID int64
	// Attempt identifica esta tentativa, a partir de 1.
	Attempt int
}

// StartResult é o resultado de StartLine.
type StartResult struct {
	// Line é nil se não há nada a fazer: a linha já fechou, ou o lote não está mais
	// em andamento.
	Line *StartedLine
	// Unclosed diz que a linha estava em execução: uma tentativa anterior pode ter
	// chamado o provedor sem registrar.
	Unclosed bool
}

// LineResult é como uma linha fechou: com Response, ou com ErrorCode.
type LineResult struct {
	Response     []byte
	ErrorCode    string
	ErrorMessage string
	// Usage nil é uma chamada sem custo conhecido.
	Usage *usage.Event
}

type lockedBatch struct {
	keyID   int64
	status  string
	expired bool
}

func lockBatch(ctx context.Context, tx pgx.Tx, id string) (lockedBatch, error) {
	var b lockedBatch
	// clock_timestamp, e não now(): now() é o começo da transação, de antes da espera
	// pela trava.
	err := tx.QueryRow(ctx, `
		SELECT api_key_id, status, expires_at <= clock_timestamp() FROM batches
		WHERE id = $1 FOR NO KEY UPDATE`, id).Scan(&b.keyID, &b.status, &b.expired)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrBatchNotFound
	}
	if err != nil {
		return b, fmt.Errorf("store: travando lote: %w", err)
	}
	return b, nil
}

// StartLine põe uma linha em execução e confirma, antes da chamada ao provedor: é o
// rastro que torna uma cobrança duplicada mensurável (ADR 0007).
func (s *Store) StartLine(ctx context.Context, batchID string, index int) (StartResult, error) {
	var res StartResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		res = StartResult{}
		b, err := lockBatch(ctx, tx, batchID)
		if err != nil {
			return err
		}
		if b.expired && (b.status == "in_progress" || b.status == "cancelling") {
			return expireBatch(ctx, tx, batchID)
		}
		if b.status != "in_progress" {
			res.Unclosed, err = abandonLine(ctx, tx, batchID, index, b.status)
			return err
		}

		line := StartedLine{APIKeyID: b.keyID}
		err = tx.QueryRow(ctx, `
			UPDATE batch_lines SET status = 'running', attempts = attempts + 1,
				unclosed_attempts = unclosed_attempts + (status = 'running')::int
			WHERE batch_id = $1 AND line_index = $2 AND status IN ('pending', 'running')
			RETURNING id, custom_id, body, attempts, old.status = 'running'`,
			batchID, index).Scan(&line.ID, &line.CustomID, &line.Body, &line.Attempt, &res.Unclosed)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("store: iniciando linha de lote: %w", err)
		}
		res.Line = &line
		return nil
	})
	if err != nil {
		return StartResult{}, err
	}
	return res, nil
}

// abandonLine fecha uma linha encontrada em execução num lote que não está mais em
// andamento. Quem a executava morreu: sem isto, um lote em cancelamento esperaria por
// ela até expirar.
func abandonLine(ctx context.Context, tx pgx.Tx, batchID string, index int, status string) (bool, error) {
	code := "batch_failed"
	if status == "cancelling" {
		code = "batch_cancelled"
	}
	tag, err := tx.Exec(ctx, `
		UPDATE batch_lines SET status = 'failed', error_code = $3, unclosed_attempts = unclosed_attempts + 1,
			error_message = 'o lote foi interrompido com a linha em execução'
		WHERE batch_id = $1 AND line_index = $2 AND status = 'running'`, batchID, index, code)
	if err != nil {
		return false, fmt.Errorf("store: abandonando linha de lote: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	return true, finishBatch(ctx, tx, batchID)
}

// CloseLine fecha uma linha em execução e grava o uso, numa transação. Se outra
// tentativa já a fechou, o resultado é descartado, mas o uso fica: a chamada foi paga.
func (s *Store) CloseLine(ctx context.Context, batchID string, index int, r LineResult) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockBatch(ctx, tx, batchID); err != nil {
			return err
		}
		status := "completed"
		if r.ErrorCode != "" {
			status = "failed"
		}
		if _, err := tx.Exec(ctx, `
			UPDATE batch_lines SET status = $3, response = $4, error_code = NULLIF($5, ''), error_message = NULLIF($6, '')
			WHERE batch_id = $1 AND line_index = $2 AND status = 'running'`,
			batchID, index, status, r.Response, r.ErrorCode, r.ErrorMessage); err != nil {
			return fmt.Errorf("store: fechando linha de lote: %w", err)
		}
		if r.Usage != nil {
			if _, err := insertUsage(ctx, tx, *r.Usage); err != nil {
				return err
			}
		}
		return finishBatch(ctx, tx, batchID)
	})
}

// ReleaseLine devolve uma linha a pendente, depois de uma falha conhecida. counted
// false desfaz a tentativa, para uma falha que não diz nada sobre a linha. Só a
// tentativa atual pode devolvê-la.
func (s *Store) ReleaseLine(ctx context.Context, batchID string, index, attempt int, counted bool) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockBatch(ctx, tx, batchID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE batch_lines SET status = 'pending', attempts = attempts - (NOT $4::boolean)::int
			WHERE batch_id = $1 AND line_index = $2 AND status = 'running' AND attempts = $3`,
			batchID, index, attempt, counted); err != nil {
			return fmt.Errorf("store: devolvendo linha de lote: %w", err)
		}
		// O lote pode estar em cancelamento, esperando só por esta linha.
		return finishBatch(ctx, tx, batchID)
	})
}

// finishBatch encerra um lote travado que não tem mais o que esperar: um em andamento,
// nenhuma linha aberta; um em cancelamento, nenhuma em execução. As que um cancelamento
// deixou sem começar fecham com erro, para toda linha sem resposta estar na saída.
func finishBatch(ctx context.Context, tx pgx.Tx, id string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE batch_lines SET status = 'failed', error_code = 'batch_cancelled',
			error_message = 'o lote foi cancelado antes de a linha começar'
		WHERE batch_id = $1 AND status = 'pending'
		  AND EXISTS (SELECT 1 FROM batches WHERE id = $1 AND status = 'cancelling')
		  AND NOT EXISTS (SELECT 1 FROM batch_lines WHERE batch_id = $1 AND status = 'running')`, id); err != nil {
		return fmt.Errorf("store: fechando linhas canceladas: %w", err)
	}
	_, err := tx.Exec(ctx, `
		UPDATE batches SET
			status       = CASE status WHEN 'cancelling' THEN 'cancelled' ELSE 'completed' END,
			cancelled_at = CASE status WHEN 'cancelling' THEN now() END,
			completed_at = CASE status WHEN 'in_progress' THEN now() END
		WHERE id = $1 AND (
			status = 'in_progress' AND NOT EXISTS (
				SELECT 1 FROM batch_lines WHERE batch_id = $1 AND status IN ('pending', 'running'))
			OR status = 'cancelling' AND NOT EXISTS (
				SELECT 1 FROM batch_lines WHERE batch_id = $1 AND status = 'running'))`, id)
	if err != nil {
		return fmt.Errorf("store: encerrando lote: %w", err)
	}
	return nil
}

// expireBatch encerra um lote travado e vencido. As linhas em execução também fecham:
// a de um worker morto esperaria para sempre, e o resultado que ainda chegasse mudaria
// a saída de um lote terminado.
func expireBatch(ctx context.Context, tx pgx.Tx, id string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE batch_lines SET status = 'failed', error_code = 'batch_expired',
			error_message = 'o lote expirou antes de a linha terminar',
			unclosed_attempts = unclosed_attempts + (status = 'running')::int
		WHERE batch_id = $1 AND status IN ('pending', 'running')`, id); err != nil {
		return fmt.Errorf("store: expirando linhas de lote: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE batches SET
			status       = CASE status WHEN 'cancelling' THEN 'cancelled' ELSE 'expired' END,
			cancelled_at = CASE status WHEN 'cancelling' THEN now() END,
			expired_at   = CASE status WHEN 'in_progress' THEN now() END
		WHERE id = $1`, id); err != nil {
		return fmt.Errorf("store: expirando lote: %w", err)
	}
	return nil
}

// ExpireBatches encerra os lotes vencidos e devolve quantos. StartLine já expira os que
// ainda têm mensagens; este pega os que não têm, que ninguém mais olharia.
func (s *Store) ExpireBatches(ctx context.Context) (int, error) {
	n := 0
	for {
		var found bool
		// Um lote por transação, para não travar vários juntos. SKIP LOCKED deixa as
		// réplicas do worker dividirem o trabalho.
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			found = false
			var id string
			err := tx.QueryRow(ctx, `
				SELECT id FROM batches
				WHERE status IN ('in_progress', 'cancelling') AND expires_at <= now()
				LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED`).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("store: buscando lotes vencidos: %w", err)
			}
			found = true
			return expireBatch(ctx, tx, id)
		})
		if err != nil || !found {
			return n, err
		}
		n++
	}
}

// OutputLine é uma linha fechada, como sai nos arquivos do lote.
type OutputLine struct {
	ID           string
	CustomID     string
	Response     []byte
	ErrorCode    string
	ErrorMessage string
}

// OutputLines devolve as linhas de um lote da chave keyID com o status pedido, completed
// ou failed, na ordem do arquivo de entrada. Só faz sentido com o lote terminado: antes,
// duas leituras podem diferir.
func (s *Store) OutputLines(ctx context.Context, keyID int64, batchID, status string) ([]OutputLine, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT l.id, l.custom_id, l.response, COALESCE(l.error_code, ''), COALESCE(l.error_message, '')
		FROM batch_lines l JOIN batches b ON b.id = l.batch_id
		WHERE b.id = $1 AND b.api_key_id = $2 AND l.status = $3
		ORDER BY l.line_index`, batchID, keyID, status)
	if err != nil {
		return nil, fmt.Errorf("store: lendo saída do lote: %w", err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowToStructByPos[OutputLine])
	if err != nil {
		return nil, fmt.Errorf("store: lendo saída do lote: %w", err)
	}
	return lines, nil
}
