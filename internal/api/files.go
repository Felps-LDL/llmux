package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/Felps-LDL/llmux/internal/store"
)

// maxFileBytes é o tamanho máximo de um arquivo de lote (ADR 0007). O corpo do pedido
// tem uma folga além disso, para os cabeçalhos do multipart.
const (
	maxFileBytes       = 10 << 20
	maxUploadBodyBytes = maxFileBytes + 64<<10
)

// FileStore guarda os arquivos de entrada dos lotes.
type FileStore interface {
	CreateFile(ctx context.Context, keyID int64, filename, purpose string, content []byte) (store.File, error)
	GetFile(ctx context.Context, keyID int64, id string) (store.File, error)
	FileContent(ctx context.Context, keyID int64, id string) ([]byte, error)
}

// fileObject é o arquivo no formato da OpenAI. O status está obsoleto na API, mas o SDK
// de Python ainda o declara obrigatório.
type fileObject struct {
	ID        string `json:"id"`
	Object    string `json:"object"`
	Bytes     int    `json:"bytes"`
	CreatedAt int64  `json:"created_at"`
	Filename  string `json:"filename"`
	Purpose   string `json:"purpose"`
	Status    string `json:"status"`
}

func toFileObject(f store.File) fileObject {
	return fileObject{ID: f.ID, Object: "file", Bytes: f.Bytes, CreatedAt: f.CreatedAt.Unix(), Filename: f.Filename, Purpose: f.Purpose, Status: "processed"}
}

// uploadFile recebe o arquivo em fluxo, parte por parte. ParseMultipartForm gravaria em
// disco o que passasse do limite de memória, e a imagem roda sem um /tmp garantido.
func (s *Server) uploadFile(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadBodyBytes)
	mr, err := r.MultipartReader()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "o pedido precisa ser multipart/form-data")
		return
	}

	var (
		purpose, filename string
		content           []byte
		gotFile           bool
	)
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeUploadError(w, err)
			return
		}
		// A ordem das partes não é garantida. As que não são conhecidas, como os
		// campos novos que o SDK passar a enviar, são ignoradas, pelo mesmo motivo
		// dos campos do chat.
		switch part.FormName() {
		case "purpose":
			v, err := io.ReadAll(io.LimitReader(part, 64))
			if err != nil {
				writeUploadError(w, err)
				return
			}
			purpose = string(v)
		case "file":
			filename, gotFile = part.FileName(), true
			content, err = readFilePart(part)
			if err != nil {
				writeUploadError(w, err)
				return
			}
		}
	}

	switch {
	case purpose != "batch":
		writeError(w, http.StatusBadRequest, "invalid_request_error", `purpose precisa ser "batch": é o único uso de arquivos neste gateway`)
		return
	case !gotFile:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "falta a parte file")
		return
	case len(content) == 0:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "o arquivo está vazio")
		return
	}

	f, err := s.files.CreateFile(r.Context(), keyFrom(r.Context()).ID, filename, purpose, content)
	if err != nil {
		slog.ErrorContext(r.Context(), "gravando arquivo", "error", err)
		writeError(w, http.StatusInternalServerError, "server_error", "não foi possível gravar o arquivo")
		return
	}
	writeJSON(w, http.StatusOK, toFileObject(f))
}

// errFileTooLarge é o arquivo acima de maxFileBytes, mesmo com o corpo dentro do teto.
var errFileTooLarge = errors.New("arquivo grande demais")

// readFilePart lê até maxFileBytes. Um byte a mais diz que o arquivo passou do limite,
// sem precisar ler o resto.
func readFilePart(part *multipart.Part) ([]byte, error) {
	var buf bytes.Buffer
	n, err := io.Copy(&buf, io.LimitReader(part, maxFileBytes+1))
	if err != nil {
		return nil, err
	}
	if n > maxFileBytes {
		return nil, errFileTooLarge
	}
	return buf.Bytes(), nil
}

func writeUploadError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) || errors.Is(err, errFileTooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "o arquivo passa de "+strconv.Itoa(maxFileBytes>>20)+" MB")
		return
	}
	writeError(w, http.StatusBadRequest, "invalid_request_error", "multipart inválido")
}

func (s *Server) getFile(w http.ResponseWriter, r *http.Request) {
	keyID, id := keyFrom(r.Context()).ID, chi.URLParam(r, "id")
	f, _, ok, err := s.batchFile(r.Context(), keyID, id)
	if !ok {
		f, err = s.files.GetFile(r.Context(), keyID, id)
	}
	if err != nil {
		writeFileError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toFileObject(f))
}

func (s *Server) fileContent(w http.ResponseWriter, r *http.Request) {
	keyID, id := keyFrom(r.Context()).ID, chi.URLParam(r, "id")
	_, content, ok, err := s.batchFile(r.Context(), keyID, id)
	if !ok {
		content, err = s.files.FileContent(r.Context(), keyID, id)
	}
	if err != nil {
		writeFileError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	if _, err := w.Write(content); err != nil {
		slog.WarnContext(r.Context(), "escrevendo arquivo", "error", err)
	}
}

func writeFileError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, store.ErrFileNotFound) || errors.Is(err, store.ErrBatchNotFound) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "arquivo não encontrado")
		return
	}
	slog.ErrorContext(r.Context(), "lendo arquivo", "error", err)
	writeError(w, http.StatusInternalServerError, "server_error", "não foi possível ler o arquivo")
}
