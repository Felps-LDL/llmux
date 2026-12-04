package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Felps-LDL/llmux/internal/store"
)

// Os arquivos de saída não são gravados: o id sai do id do lote, e o conteúdo é montado
// das linhas a cada leitura (ADR 0007). Um id de arquivo enviado só tem maiúsculas e
// números depois de "file-", então os prefixos não colidem.
const (
	batchIDPrefix    = "batch_"
	outputFilePrefix = "file-batch_output_"
	errorFilePrefix  = "file-batch_error_"
)

// finishedAt devolve quando o lote terminou com uma saída que não muda mais. Um lote
// falho não tem saída: ele nunca foi aceito.
func finishedAt(b store.Batch) *time.Time {
	switch b.Status {
	case "completed":
		return b.CompletedAt
	case "expired":
		return b.ExpiredAt
	case "cancelled":
		return b.CancelledAt
	}
	return nil
}

// outputFileIDs devolve os ids dos arquivos do lote. Um arquivo que sairia vazio não
// existe, como na OpenAI.
func outputFileIDs(b store.Batch) (output, errorFile *string) {
	if finishedAt(b) == nil {
		return nil, nil
	}
	suffix := strings.TrimPrefix(b.ID, batchIDPrefix)
	if b.CompletedLines > 0 {
		output = new(outputFilePrefix + suffix)
	}
	if b.FailedLines > 0 {
		errorFile = new(errorFilePrefix + suffix)
	}
	return output, errorFile
}

type outputResponse struct {
	StatusCode int             `json:"status_code"`
	RequestID  string          `json:"request_id"`
	Body       json.RawMessage `json:"body"`
}

type outputError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type outputLine struct {
	ID       string          `json:"id"`
	CustomID string          `json:"custom_id"`
	Response *outputResponse `json:"response"`
	Error    *outputError    `json:"error"`
}

// batchFile monta um arquivo de saída a partir do id. ok diz se o id é de um.
func (s *Server) batchFile(ctx context.Context, keyID int64, id string) (f store.File, content []byte, ok bool, err error) {
	suffix, isOutput := strings.CutPrefix(id, outputFilePrefix)
	isError := false
	if !isOutput {
		suffix, isError = strings.CutPrefix(id, errorFilePrefix)
	}
	if s.batches == nil || (!isOutput && !isError) {
		return store.File{}, nil, false, nil
	}
	b, err := s.batches.GetBatch(ctx, keyID, batchIDPrefix+suffix)
	if err != nil {
		return store.File{}, nil, true, err
	}
	output, errorFile := outputFileIDs(b)
	status, name, purpose, wanted := "completed", "output", "batch_output", output
	if isError {
		status, name, wanted = "failed", "error", errorFile
	}
	if wanted == nil {
		return store.File{}, nil, true, store.ErrFileNotFound
	}

	lines, err := s.batches.OutputLines(ctx, keyID, b.ID, status)
	if err != nil {
		return store.File{}, nil, true, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, l := range lines {
		out := outputLine{ID: l.ID, CustomID: l.CustomID}
		if l.ErrorCode == "" {
			out.Response = &outputResponse{StatusCode: http.StatusOK, RequestID: l.ID, Body: l.Response}
		} else {
			out.Error = &outputError{Code: l.ErrorCode, Message: l.ErrorMessage}
		}
		if err := enc.Encode(out); err != nil {
			return store.File{}, nil, true, fmt.Errorf("api: montando a saída do lote: %w", err)
		}
	}
	return store.File{
		ID: id, APIKeyID: keyID, Filename: b.ID + "_" + name + ".jsonl", Purpose: purpose,
		Bytes: buf.Len(), CreatedAt: *finishedAt(b),
	}, buf.Bytes(), true, nil
}
