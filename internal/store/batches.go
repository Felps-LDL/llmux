package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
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
	// conta, ou criar e cancelar em laço derrubaria a cota.
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(sum(total_lines), 0) FROM batches
		WHERE api_key_id = $1 AND created_at >= date_trunc('day', now(), 'UTC')`,
		keyID).Scan(&used); err != nil {
		return fmt.Errorf("store: somando a cota: %w", err)
	}
	if used+len(n.Lines) > limit {
		return &QuotaError{Limit: limit, Used: used, Requested: len(n.Lines)}
	}
	return nil
}
