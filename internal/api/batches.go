package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/Felps-LDL/llmux/internal/provider"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
)

const (
	maxBatchLines = 1000
	// O corpo do pedido só tem o id do arquivo e alguns campos.
	maxBatchBodyBytes = 64 << 10
	batchWindow       = "24h"
	// Um token tem ao menos um byte, então isto limita também os tokens de entrada de
	// uma linha, que max_tokens não limita (ADR 0007).
	maxBatchLineBytes = 64 << 10
	// O prazo para publicar todas as linhas. Cabe nos 30 s do desligamento do
	// servidor HTTP.
	batchPublishTimeout = 15 * time.Second
)

// BatchStore guarda os lotes.
type BatchStore interface {
	CreateBatch(ctx context.Context, keyID int64, n store.NewBatch) (store.Batch, error)
	GetBatch(ctx context.Context, keyID int64, id string) (store.Batch, error)
	CancelBatch(ctx context.Context, keyID int64, id string) (store.Batch, error)
	FailBatch(ctx context.Context, id string) error
	OutputLines(ctx context.Context, keyID int64, batchID, status string) ([]store.OutputLine, error)
}

// LinePublisher publica as linhas de um lote na fila.
type LinePublisher interface {
	PublishLines(ctx context.Context, batchID string, n int) error
}

// BatchLimits são os limites de lote das chaves que não têm limites próprios.
type BatchLimits struct {
	LinesPerDay      int
	MaxTokensPerLine int
}

type batchRequest struct {
	InputFileID      string `json:"input_file_id"`
	Endpoint         string `json:"endpoint"`
	CompletionWindow string `json:"completion_window"`
}

type batchCounts struct {
	Total     int `json:"total"`
	Completed int `json:"completed"`
	Failed    int `json:"failed"`
}

type batchObject struct {
	ID               string      `json:"id"`
	Object           string      `json:"object"`
	Endpoint         string      `json:"endpoint"`
	InputFileID      string      `json:"input_file_id"`
	CompletionWindow string      `json:"completion_window"`
	Status           string      `json:"status"`
	OutputFileID     *string     `json:"output_file_id"`
	ErrorFileID      *string     `json:"error_file_id"`
	CreatedAt        int64       `json:"created_at"`
	ExpiresAt        int64       `json:"expires_at"`
	FailedAt         *int64      `json:"failed_at"`
	CancellingAt     *int64      `json:"cancelling_at"`
	CancelledAt      *int64      `json:"cancelled_at"`
	CompletedAt      *int64      `json:"completed_at"`
	ExpiredAt        *int64      `json:"expired_at"`
	RequestCounts    batchCounts `json:"request_counts"`
}

func toBatchObject(b store.Batch) batchObject {
	output, errorFile := outputFileIDs(b)
	return batchObject{
		OutputFileID: output, ErrorFileID: errorFile,
		ID: b.ID, Object: "batch", Endpoint: b.Endpoint, InputFileID: b.InputFileID,
		CompletionWindow: b.CompletionWindow, Status: b.Status,
		CreatedAt: b.CreatedAt.Unix(), ExpiresAt: b.ExpiresAt.Unix(),
		FailedAt: unixOrNil(b.FailedAt), CancellingAt: unixOrNil(b.CancellingAt), CancelledAt: unixOrNil(b.CancelledAt),
		CompletedAt: unixOrNil(b.CompletedAt), ExpiredAt: unixOrNil(b.ExpiredAt),
		RequestCounts: batchCounts{Total: b.TotalLines, Completed: b.CompletedLines, Failed: b.FailedLines},
	}
}

func unixOrNil(t *time.Time) *int64 {
	if t == nil {
		return nil
	}
	return new(t.Unix())
}

func (s *Server) createBatch(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBatchBodyBytes)
	var in batchRequest
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "corpo do pedido não é um JSON válido")
		return
	}
	switch {
	case in.Endpoint != chatPath:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "endpoint precisa ser "+chatPath)
		return
	case in.CompletionWindow != batchWindow:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "completion_window precisa ser "+batchWindow)
		return
	}

	key := keyFrom(r.Context())
	content, err := s.files.FileContent(r.Context(), key.ID, in.InputFileID)
	if err != nil {
		writeFileError(w, r, err)
		return
	}
	maxTokens := s.batchLimits.MaxTokensPerLine
	if key.Limits.BatchMaxTokensPerLine > 0 {
		maxTokens = key.Limits.BatchMaxTokensPerLine
	}
	lines, err := parseBatchLines(content, in.Endpoint, maxTokens)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}

	b, err := s.batches.CreateBatch(r.Context(), key.ID, store.NewBatch{
		InputFileID: in.InputFileID, Endpoint: in.Endpoint, CompletionWindow: in.CompletionWindow,
		Lines: lines, DefaultLinesPerDay: s.batchLimits.LinesPerDay,
	})
	var quota *store.QuotaError
	switch {
	case errors.As(err, &quota):
		// Os SDKs da OpenAI repetem um 429 sozinhos, e a cota só volta na virada do dia.
		w.Header().Set("X-Should-Retry", "false")
		writeError(w, http.StatusTooManyRequests, "rate_limit_error", fmt.Sprintf(
			"cota diária de linhas de lote excedida: limite %d, já usadas %d, este lote pede %d. "+
				"A cota renova às 00:00 UTC. Lotes cancelados continuam contando: se cancelar devolvesse "+
				"a cota, criar e cancelar em sequência anularia o limite.",
			quota.Limit, quota.Used, quota.Requested))
		return
	case err != nil:
		slog.ErrorContext(r.Context(), "criando lote", "error", err)
		writeError(w, http.StatusInternalServerError, "server_error", "não foi possível criar o lote")
		return
	}

	// Sem o cancelamento do pedido: um lote falho não conta na cota, e um cliente que
	// desconectasse no meio da publicação teria linhas processadas de graça.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), batchPublishTimeout)
	defer cancel()
	if err := s.batchLines.PublishLines(ctx, b.ID, b.TotalLines); err != nil {
		slog.ErrorContext(ctx, "publicando lote", "batch_id", b.ID, "error", err)
		// Um prazo novo: o da publicação pode ser justamente o que acabou.
		failCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
		defer cancel()
		if err := s.batches.FailBatch(failCtx, b.ID); err != nil {
			slog.ErrorContext(failCtx, "marcando lote como falho", "batch_id", b.ID, "error", err)
		}
		writeError(w, http.StatusServiceUnavailable, "server_error", "a fila de lotes está indisponível; o lote não foi aceito e não conta na cota, tente de novo")
		return
	}
	writeJSON(w, http.StatusOK, toBatchObject(b))
}

func (s *Server) getBatch(w http.ResponseWriter, r *http.Request) {
	b, err := s.batches.GetBatch(r.Context(), keyFrom(r.Context()).ID, chi.URLParam(r, "id"))
	if err != nil {
		writeBatchError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toBatchObject(b))
}

func (s *Server) cancelBatch(w http.ResponseWriter, r *http.Request) {
	b, err := s.batches.CancelBatch(r.Context(), keyFrom(r.Context()).ID, chi.URLParam(r, "id"))
	if err != nil {
		writeBatchError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toBatchObject(b))
}

func writeBatchError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrBatchNotFound):
		writeError(w, http.StatusNotFound, "invalid_request_error", "lote não encontrado")
	case errors.Is(err, store.ErrBatchFinished):
		// 400, e não 409: os SDKs da OpenAI repetem um 409 sozinhos.
		writeError(w, http.StatusBadRequest, "invalid_request_error", "o lote já terminou e não pode ser cancelado")
	default:
		slog.ErrorContext(r.Context(), "acessando lote", "error", err)
		writeError(w, http.StatusInternalServerError, "server_error", "não foi possível acessar o lote")
	}
}

// parseBatchLines valida o arquivo inteiro: um lote aceito pela metade deixaria o
// cliente sem saber quais linhas valeram.
func parseBatchLines(content []byte, endpoint string, maxTokens int) ([]store.BatchLine, error) {
	var lines []store.BatchLine
	seen := map[string]bool{}
	number := 0
	for raw := range bytes.SplitSeq(content, []byte("\n")) {
		number++
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 {
			continue
		}
		if len(lines) == maxBatchLines {
			return nil, fmt.Errorf("o arquivo passa de %d linhas", maxBatchLines)
		}
		if len(raw) > maxBatchLineBytes {
			return nil, fmt.Errorf("linha %d: passa de %d bytes", number, maxBatchLineBytes)
		}
		line, err := parseBatchLine(raw, endpoint, maxTokens)
		if err != nil {
			return nil, fmt.Errorf("linha %d: %w", number, err)
		}
		if seen[line.CustomID] {
			return nil, fmt.Errorf("linha %d: custom_id %q repetido", number, line.CustomID)
		}
		seen[line.CustomID] = true
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return nil, errors.New("o arquivo não tem linhas")
	}
	return lines, nil
}

func parseBatchLine(raw []byte, endpoint string, maxTokens int) (store.BatchLine, error) {
	var in struct {
		CustomID string          `json:"custom_id"`
		Method   string          `json:"method"`
		URL      string          `json:"url"`
		Body     json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return store.BatchLine{}, errors.New("não é um JSON válido")
	}
	switch {
	case in.CustomID == "":
		return store.BatchLine{}, errors.New("custom_id é obrigatório")
	// O Postgres não guarda o caractere nulo em text, e a gravação viraria um 500.
	case strings.ContainsRune(in.CustomID, 0):
		return store.BatchLine{}, errors.New("custom_id tem um caractere nulo")
	case in.Method != http.MethodPost:
		return store.BatchLine{}, errors.New("method precisa ser POST")
	case in.URL != endpoint:
		return store.BatchLine{}, fmt.Errorf("url precisa ser %s, o endpoint do lote", endpoint)
	case len(in.Body) == 0:
		return store.BatchLine{}, errors.New("body é obrigatório")
	}

	var body chatRequest
	if err := json.Unmarshal(in.Body, &body); err != nil {
		return store.BatchLine{}, errors.New("body não é um pedido de chat válido")
	}
	if body.Stream {
		return store.BatchLine{}, errors.New("stream não é aceito em lote")
	}
	// A mesma conversão do caminho online, para o limite conferido ser o que chega ao
	// provedor: max_completion_tokens prevalece sobre max_tokens.
	req, err := toProviderRequest(body)
	if err != nil {
		return store.BatchLine{}, err
	}
	switch {
	// Sem limite de saída, a cota em linhas não limita o gasto (ADR 0007).
	case req.MaxTokens == 0:
		return store.BatchLine{}, errors.New("max_tokens (ou max_completion_tokens) é obrigatório em lote")
	case req.MaxTokens > maxTokens:
		return store.BatchLine{}, fmt.Errorf("max_tokens %d passa do limite da chave por linha, %d", req.MaxTokens, maxTokens)
	}
	return store.BatchLine{CustomID: in.CustomID, Body: in.Body}, nil
}

// ParseChat lê o corpo de um pedido de chat pelas regras do caminho online. O worker o
// usa nas linhas dos lotes, para o que foi validado na criação ser o que é enviado.
func ParseChat(body []byte) (model string, req provider.ChatRequest, err error) {
	var in chatRequest
	if err := json.Unmarshal(body, &in); err != nil {
		return "", provider.ChatRequest{}, errors.New("body não é um pedido de chat válido")
	}
	req, err = toProviderRequest(in)
	return in.Model, req, err
}

// CompletionBody é o corpo de uma resposta de chat, o mesmo do caminho online.
func CompletionBody(model string, resp provider.ChatResponse) ([]byte, error) {
	return json.Marshal(newCompletion(model, resp))
}

// BatchError traduz o erro do router para o código e a mensagem de uma linha, com o
// mesmo cuidado de writeRouterError: o detalhe do provedor não vai ao cliente.
func BatchError(err error) (code, message string) {
	switch {
	case errors.Is(err, router.ErrUnknownModel):
		return "model_not_found", "o modelo não existe"
	case errors.Is(err, provider.ErrUnavailable):
		return "provider_unavailable", "provedores indisponíveis"
	case errors.Is(err, provider.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return "provider_timeout", "tempo esgotado ao chamar os provedores"
	default:
		return "provider_rejected", "o provedor recusou o pedido"
	}
}
