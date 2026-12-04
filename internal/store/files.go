package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrFileNotFound indica um arquivo inexistente ou de outra chave. Os dois são o mesmo
// erro de propósito: distinguir confirmaria a quem pergunta que o id existe.
var ErrFileNotFound = errors.New("store: arquivo não encontrado")

// File são os metadados de um arquivo, sem o conteúdo.
type File struct {
	ID        string
	APIKeyID  int64
	Filename  string
	Purpose   string
	Bytes     int
	CreatedAt time.Time
}

// CreateFile grava um arquivo da chave keyID.
func (s *Store) CreateFile(ctx context.Context, keyID int64, filename, purpose string, content []byte) (File, error) {
	f := File{ID: "file-" + rand.Text(), APIKeyID: keyID, Filename: filename, Purpose: purpose, Bytes: len(content)}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO files (id, api_key_id, filename, purpose, bytes, content)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING created_at`,
		f.ID, keyID, filename, purpose, f.Bytes, content).Scan(&f.CreatedAt)
	if err != nil {
		return File{}, fmt.Errorf("store: gravando arquivo: %w", err)
	}
	return f, nil
}

// GetFile devolve os metadados de um arquivo da chave keyID.
func (s *Store) GetFile(ctx context.Context, keyID int64, id string) (File, error) {
	f := File{ID: id, APIKeyID: keyID}
	err := s.pool.QueryRow(ctx, `
		SELECT filename, purpose, bytes, created_at FROM files
		WHERE id = $1 AND api_key_id = $2`,
		id, keyID).Scan(&f.Filename, &f.Purpose, &f.Bytes, &f.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return File{}, ErrFileNotFound
	}
	if err != nil {
		return File{}, fmt.Errorf("store: buscando arquivo: %w", err)
	}
	return f, nil
}

// FileContent devolve o conteúdo de um arquivo da chave keyID. Separado de GetFile
// para a consulta dos metadados não carregar até 10 MB à toa.
func (s *Store) FileContent(ctx context.Context, keyID int64, id string) ([]byte, error) {
	var content []byte
	err := s.pool.QueryRow(ctx, `SELECT content FROM files WHERE id = $1 AND api_key_id = $2`, id, keyID).Scan(&content)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrFileNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: lendo arquivo: %w", err)
	}
	return content, nil
}
