package store_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/Felps-LDL/llmux/internal/store"
)

// Verifica, contra o Postgres de verdade, o que o fake da API só imita: o bytea volta
// byte a byte, inclusive bytes que não são texto válido, e o dono é parte da consulta.
// Um WHERE sem api_key_id passaria em todos os testes da API, que usam o fake.
func TestArquivoPertenceAChaveQueOEnviou(t *testing.T) {
	reset(t)
	s := store.New(pool)
	owner, other := newKey(t), newKey(t)
	content := []byte("{\"custom_id\":\"a\"}\r\n\x00\xff\n")

	f, err := s.CreateFile(t.Context(), owner, "lote.jsonl", "batch", content)
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if got, err := s.FileContent(t.Context(), owner, f.ID); err != nil || !bytes.Equal(got, content) {
		t.Errorf("FileContent = (%q, %v), want %q", got, err, content)
	}
	if got, err := s.GetFile(t.Context(), owner, f.ID); err != nil || got.Bytes != len(content) || got.CreatedAt.IsZero() {
		t.Errorf("GetFile = (%+v, %v)", got, err)
	}

	if _, err := s.GetFile(t.Context(), other, f.ID); !errors.Is(err, store.ErrFileNotFound) {
		t.Errorf("GetFile pela outra chave: erro = %v, want ErrFileNotFound", err)
	}
	if _, err := s.FileContent(t.Context(), other, f.ID); !errors.Is(err, store.ErrFileNotFound) {
		t.Errorf("FileContent pela outra chave: erro = %v, want ErrFileNotFound", err)
	}
}
