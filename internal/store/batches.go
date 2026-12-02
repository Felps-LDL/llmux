package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrBatchNotFound indica um lote inexistente ou de outra chave, como
	// ErrFileNotFound.
	ErrBatchNotFound = errors.New("store: lote não encontrado")
	// ErrBatchFinished indica um lote que já terminou e não pode ser cancelado.
	ErrBatchFinished = errors.New("store: lote já terminou")
)

// batchWindow é o único completion_window aceito, "24h", como na OpenAI.
const batchWindow = 24 * time.Hour

// QuotaError indica um lote que passaria da cota diária de linhas da chave.
type QuotaError struct {
	Limit, Used, Requested int
}

func (e *QuotaError) Error() string {
	return fmt.Sprintf("store: cota diária de linhas de lote excedida: limite %d, usadas %d, pedidas %d", e.Limit, e.Used, e.Requested)
}

// BatchLine é uma linha já validada do arquivo de entrada.
type BatchLine struct {
	CustomID string
	Body     []byte
}

// NewBatch são os dados de um lote a criar.
type NewBatch struct {
	InputFileID      string
	Endpoint         string
	CompletionWindow string
	Lines            []BatchLine
	// DefaultLinesPerDay vale para a chave sem cota própria.
	DefaultLinesPerDay int
}

// Batch é um lote, sem as linhas.
type Batch struct {
	ID               string
	InputFileID      string
	Endpoint         string
	CompletionWindow string
	Status           string
	TotalLines       int
	CreatedAt        time.Time
	ExpiresAt        time.Time
	// Nil até o lote passar por cada estado.
	FailedAt, CancellingAt, CancelledAt *time.Time
	CompletedLines, FailedLines         int
}

// CreateBatch confere a cota diária e grava o lote com as linhas, ou nada. Acima da
// cota, devolve *QuotaError.
func (s *Store) CreateBatch(ctx context.Context, keyID int64, n NewBatch) (Batch, error) {
	b := Batch{
		ID: "batch_" + rand.Text(), InputFileID: n.InputFileID, Endpoint: n.Endpoint,
		CompletionWindow: n.CompletionWindow, TotalLines: len(n.Lines),
		// Nasce em andamento: a validação já terminou, e um worker que recebesse uma
		// linha de um lote ainda "em validação" a descartaria.
		Status: "in_progress",
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := checkQuota(ctx, tx, keyID, n); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO batches (id, api_key_id, input_file_id, endpoint, completion_window, status, total_lines, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, now() + $8::interval)
			RETURNING created_at, expires_at`,
			b.ID, keyID, b.InputFileID, b.Endpoint, b.CompletionWindow, b.Status, b.TotalLines, batchWindow,
		).Scan(&b.CreatedAt, &b.ExpiresAt); err != nil {
			return fmt.Errorf("store: gravando lote: %w", err)
		}
		// COPY em vez de um INSERT por linha: mil idas ao banco segurariam a trava da
		// chave por todo esse tempo.
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"batch_lines"},
			[]string{"batch_id", "line_index", "id", "custom_id", "body"},
			pgx.CopyFromSlice(len(n.Lines), func(i int) ([]any, error) {
				l := n.Lines[i]
				return []any{b.ID, i, "batch_req_" + rand.Text(), l.CustomID, l.Body}, nil
			})); err != nil {
			return fmt.Errorf("store: gravando linhas do lote: %w", err)
		}
		return nil
	})
	if err != nil {
		return Batch{}, err
	}
	return b, nil
}

// checkQuota trava a chave e confere a cota. São dois comandos de propósito: no READ
// COMMITTED, cada comando vê o que foi confirmado até ele começar. Num comando só, a
// soma usaria a visão de antes da espera pela trava, sem o lote que a segurava.
func checkQuota(ctx context.Context, tx pgx.Tx, keyID int64, n NewBatch) error {
	var limit, used int
	// NO KEY UPDATE, e não UPDATE: todo INSERT com referência a api_keys pega FOR KEY
	// SHARE na chave, que conflita com FOR UPDATE. Criar um lote pararia a gravação
	// de uso e os uploads da mesma chave.
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(batch_lines_per_day, $2) FROM api_keys
		WHERE id = $1 AND revoked_at IS NULL FOR NO KEY UPDATE`,
		keyID, n.DefaultLinesPerDay).Scan(&limit)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrKeyNotFound
	}
	if err != nil {
		return fmt.Errorf("store: travando a chave: %w", err)
	}

	// O 'UTC' explícito: sem ele, o dia seria o do fuso da sessão. Um lote cancelado
	// conta, ou criar e cancelar em laço derrubaria a cota. Um que falhou não: é o
	// broker fora do ar, que o cliente não controla, e o 503 manda repetir.
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(sum(total_lines), 0) FROM batches
		WHERE api_key_id = $1 AND created_at >= date_trunc('day', now(), 'UTC')
		  AND status <> 'failed'`,
		keyID).Scan(&used); err != nil {
		return fmt.Errorf("store: somando a cota: %w", err)
	}
	if used+len(n.Lines) > limit {
		return &QuotaError{Limit: limit, Used: used, Requested: len(n.Lines)}
	}
	return nil
}

// GetBatch devolve um lote da chave keyID, com a contagem das linhas.
func (s *Store) GetBatch(ctx context.Context, keyID int64, id string) (Batch, error) {
	b := Batch{ID: id}
	// Um comando só: o estado e as contagens vêm da mesma visão do banco.
	err := s.pool.QueryRow(ctx, `
		SELECT b.input_file_id, b.endpoint, b.completion_window, b.status, b.total_lines,
		       b.created_at, b.expires_at, b.failed_at, b.cancelling_at, b.cancelled_at,
		       (SELECT count(*) FROM batch_lines l WHERE l.batch_id = b.id AND l.status = 'completed'),
		       (SELECT count(*) FROM batch_lines l WHERE l.batch_id = b.id AND l.status = 'failed')
		FROM batches b WHERE b.id = $1 AND b.api_key_id = $2`, id, keyID,
	).Scan(&b.InputFileID, &b.Endpoint, &b.CompletionWindow, &b.Status, &b.TotalLines,
		&b.CreatedAt, &b.ExpiresAt, &b.FailedAt, &b.CancellingAt, &b.CancelledAt,
		&b.CompletedLines, &b.FailedLines)
	if errors.Is(err, pgx.ErrNoRows) {
		return Batch{}, ErrBatchNotFound
	}
	if err != nil {
		return Batch{}, fmt.Errorf("store: buscando lote: %w", err)
	}
	return b, nil
}

// FailBatch marca como falho um lote em andamento que não pôde ser publicado. Um lote
// que saiu desse estado no meio tempo, como um cancelado, fica como está.
func (s *Store) FailBatch(ctx context.Context, id string) error {
	if _, err := s.pool.Exec(ctx, `
		UPDATE batches SET status = 'failed', failed_at = now()
		WHERE id = $1 AND status = 'in_progress'`, id); err != nil {
		return fmt.Errorf("store: marcando lote como falho: %w", err)
	}
	return nil
}

// CancelBatch cancela um lote da chave keyID. Sem linhas em execução, ele já sai
// cancelado; com elas, fica em cancelamento até a última fechar. Cancelar de novo não
// muda nada, e um lote terminado é ErrBatchFinished.
func (s *Store) CancelBatch(ctx context.Context, keyID int64, id string) (Batch, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE batches SET status = 'cancelling', cancelling_at = now()
			WHERE id = $1 AND api_key_id = $2 AND status = 'in_progress'`, id, keyID)
		if err != nil {
			return fmt.Errorf("store: cancelando lote: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		// Um comando separado, depois de travar o lote: o worker também o trava para
		// pôr uma linha em execução (ADR 0007), então toda linha que começou antes
		// já está visível aqui, e nenhuma começa depois.
		if _, err := tx.Exec(ctx, `
			UPDATE batches SET status = 'cancelled', cancelled_at = now()
			WHERE id = $1 AND NOT EXISTS (
				SELECT 1 FROM batch_lines WHERE batch_id = $1 AND status = 'running')`, id); err != nil {
			return fmt.Errorf("store: cancelando lote: %w", err)
		}
		return nil
	})
	if err != nil {
		return Batch{}, err
	}
	b, err := s.GetBatch(ctx, keyID, id)
	if err != nil {
		return Batch{}, err
	}
	if b.Status != "cancelling" && b.Status != "cancelled" {
		return Batch{}, ErrBatchFinished
	}
	return b, nil
}
