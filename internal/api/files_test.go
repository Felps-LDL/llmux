package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
)

type storedFile struct {
	meta    store.File
	content []byte
}

// fakeFiles guarda os arquivos em memória e respeita o dono, como o store de verdade.
type fakeFiles struct {
	mu    sync.Mutex
	files map[string]storedFile
	next  int
}

func newFakeFiles() *fakeFiles { return &fakeFiles{files: map[string]storedFile{}} }

func (f *fakeFiles) CreateFile(_ context.Context, keyID int64, filename, purpose string, content []byte) (store.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	meta := store.File{ID: "file-" + string(rune('a'+f.next)), APIKeyID: keyID, Filename: filename, Purpose: purpose, Bytes: len(content), CreatedAt: time.Unix(1700000000, 0)}
	f.files[meta.ID] = storedFile{meta: meta, content: bytes.Clone(content)}
	return meta, nil
}

func (f *fakeFiles) get(keyID int64, id string) (storedFile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sf, ok := f.files[id]
	if !ok || sf.meta.APIKeyID != keyID {
		return storedFile{}, store.ErrFileNotFound
	}
	return sf, nil
}

func (f *fakeFiles) GetFile(_ context.Context, keyID int64, id string) (store.File, error) {
	sf, err := f.get(keyID, id)
	return sf.meta, err
}

func (f *fakeFiles) FileContent(_ context.Context, keyID int64, id string) ([]byte, error) {
	sf, err := f.get(keyID, id)
	return sf.content, err
}

func newFilesHandler(files api.FileStore) http.Handler {
	r := router.New(map[string][]router.Route{}, time.Second, router.BreakerConfig{Threshold: 1, Cooldown: time.Minute})
	return api.New(api.Options{Router: r, Keys: keys{testKey: {ID: 7}, "llmux_outra": {ID: 8}}, Files: files}).Handler()
}

// multipartBody monta o corpo como o SDK da OpenAI monta. Com file == nil, a parte do
// arquivo não vai.
func multipartBody(t *testing.T, purpose string, file []byte) (*bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("purpose", purpose); err != nil {
		t.Fatal(err)
	}
	if file != nil {
		fw, err := mw.CreateFormFile("file", "lote.jsonl")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(file); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	return &buf, mw.FormDataContentType()
}

func do(t *testing.T, h http.Handler, method, path, key string, body *bytes.Buffer, contentType string) *httptest.ResponseRecorder {
	t.Helper()
	if body == nil {
		body = &bytes.Buffer{}
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, body)
	req.Header.Set("Authorization", "Bearer "+key)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// Verifica a ida e a volta que o SDK faz num lote: o arquivo enviado tem que voltar
// byte a byte. O arquivo é a entrada do lote, e uma linha mudada no caminho (uma quebra
// de linha trocada, um BOM removido) mudaria um pedido sem erro nenhum. E os
// metadados precisam ter os campos que o SDK lê, com o tamanho real.
func TestArquivoEnviadoVoltaByteAByte(t *testing.T) {
	h := newFilesHandler(newFakeFiles())
	content := []byte("{\"custom_id\": \"a\"}\r\n{\"custom_id\": \"b\"}\n")
	body, ct := multipartBody(t, "batch", content)

	rec := do(t, h, http.MethodPost, "/v1/files", testKey, body, ct)
	if rec.Code != http.StatusOK {
		t.Fatalf("upload: status %d, corpo %s", rec.Code, rec.Body)
	}
	var f struct {
		ID       string `json:"id"`
		Object   string `json:"object"`
		Bytes    int    `json:"bytes"`
		Filename string `json:"filename"`
		Purpose  string `json:"purpose"`
		Status   string `json:"status"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&f); err != nil {
		t.Fatalf("decodificando: %v", err)
	}
	if f.Object != "file" || f.Bytes != len(content) || f.Filename != "lote.jsonl" || f.Purpose != "batch" || f.Status != "processed" {
		t.Errorf("metadados = %+v", f)
	}

	rec = do(t, h, http.MethodGet, "/v1/files/"+f.ID+"/content", testKey, nil, "")
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), content) {
		t.Errorf("conteúdo = (%d, %q), want (200, %q)", rec.Code, rec.Body.Bytes(), content)
	}
}

// Verifica o que é recusado no envio, e com qual status: o cliente precisa distinguir
// "mande de novo, menor" (413) de "o pedido está errado" (400). E nada recusado pode
// ser gravado.
func TestEnvioRecusado(t *testing.T) {
	tooBig := bytes.Repeat([]byte("x"), 10<<20+1)
	tests := []struct {
		name       string
		purpose    string
		file       []byte
		notMulti   bool
		wantStatus int
	}{
		// O fine-tuning e os assistentes usam outros purposes, que este gateway não tem.
		{name: "purpose de outro uso", purpose: "fine-tune", file: []byte("x"), wantStatus: http.StatusBadRequest},
		{name: "sem a parte file", purpose: "batch", wantStatus: http.StatusBadRequest},
		{name: "arquivo vazio", purpose: "batch", file: []byte{}, wantStatus: http.StatusBadRequest},
		// Um byte acima do limite: o caso que um erro de "maior que" contra "maior ou
		// igual" deixaria passar.
		{name: "um byte acima de 10 MB", purpose: "batch", file: tooBig, wantStatus: http.StatusRequestEntityTooLarge},
		{name: "JSON em vez de multipart", notMulti: true, wantStatus: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := newFakeFiles()
			h := newFilesHandler(files)
			body, ct := multipartBody(t, tt.purpose, tt.file)
			if tt.notMulti {
				body, ct = bytes.NewBufferString(`{"purpose": "batch"}`), "application/json"
			}
			rec := do(t, h, http.MethodPost, "/v1/files", testKey, body, ct)
			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (corpo %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if len(files.files) != 0 {
				t.Errorf("%d arquivos gravados num envio recusado", len(files.files))
			}
		})
	}

	t.Run("exatamente 10 MB passa", func(t *testing.T) {
		body, ct := multipartBody(t, "batch", tooBig[:10<<20])
		if rec := do(t, newFilesHandler(newFakeFiles()), http.MethodPost, "/v1/files", testKey, body, ct); rec.Code != http.StatusOK {
			t.Errorf("status = %d, want 200", rec.Code)
		}
	})
}

// Verifica o isolamento entre chaves: o arquivo de outra chave é 404, nos metadados e
// no conteúdo, igual a um id que não existe. Um 403 diria a quem tenta ids ao acaso
// que acertou um.
func TestArquivoDeOutraChaveNaoExiste(t *testing.T) {
	h := newFilesHandler(newFakeFiles())
	body, ct := multipartBody(t, "batch", []byte("segredo de outra chave"))
	rec := do(t, h, http.MethodPost, "/v1/files", testKey, body, ct)
	var f struct{ ID string }
	if err := json.NewDecoder(rec.Body).Decode(&f); err != nil {
		t.Fatalf("decodificando: %v", err)
	}

	for _, path := range []string{"/v1/files/" + f.ID, "/v1/files/" + f.ID + "/content", "/v1/files/file-inexistente"} {
		rec := do(t, h, http.MethodGet, path, "llmux_outra", nil, "")
		if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "segredo") {
			t.Errorf("GET %s pela outra chave = (%d, %s), want 404 sem o conteúdo", path, rec.Code, rec.Body)
		}
	}
}
