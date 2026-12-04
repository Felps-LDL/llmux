package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/api"
	"github.com/Felps-LDL/llmux/internal/router"
	"github.com/Felps-LDL/llmux/internal/store"
)

type fakeBatches struct {
	// batch não nil é o que GetBatch devolve ao dono, e lines as linhas por status.
	batch   *store.Batch
	lines   map[string][]store.OutputLine
	created []store.NewBatch
	failed  []string
	err     error
	// publish nil publica com sucesso.
	publish   func(ctx context.Context) error
	published int
}

func (f *fakeBatches) GetBatch(_ context.Context, keyID int64, id string) (store.Batch, error) {
	if keyID != 7 || id != "batch_1" {
		return store.Batch{}, store.ErrBatchNotFound
	}
	if f.batch != nil {
		return *f.batch, f.err
	}
	return store.Batch{ID: id, Status: "in_progress", TotalLines: 5, CompletedLines: 3, FailedLines: 1}, f.err
}

func (f *fakeBatches) CancelBatch(ctx context.Context, keyID int64, id string) (store.Batch, error) {
	b, err := f.GetBatch(ctx, keyID, id)
	b.Status, b.CancellingAt = "cancelling", new(time.Unix(300, 0))
	return b, err
}

func (f *fakeBatches) OutputLines(_ context.Context, _ int64, _, status string) ([]store.OutputLine, error) {
	return f.lines[status], nil
}

func (f *fakeBatches) FailBatch(ctx context.Context, id string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	f.failed = append(f.failed, id)
	return nil
}

func (f *fakeBatches) PublishLines(ctx context.Context, _ string, n int) error {
	f.published += n
	if f.publish != nil {
		return f.publish(ctx)
	}
	return nil
}

func (f *fakeBatches) CreateBatch(_ context.Context, _ int64, n store.NewBatch) (store.Batch, error) {
	if f.err != nil {
		return store.Batch{}, f.err
	}
	f.created = append(f.created, n)
	return store.Batch{ID: "batch_1", InputFileID: n.InputFileID, Endpoint: n.Endpoint, CompletionWindow: n.CompletionWindow,
		Status: "in_progress", TotalLines: len(n.Lines), CreatedAt: time.Unix(100, 0), ExpiresAt: time.Unix(200, 0)}, nil
}

func line(id, extra string) string {
	return fmt.Sprintf(`{"custom_id":%q,"method":"POST","url":"/v1/chat/completions","body":{"model":"fast","messages":[{"role":"user","content":"oi"}]%s}}`, id, extra)
}

func lineOfSize(n int) string {
	l := line("a", capped)
	return strings.Replace(l, `"oi"`, `"`+strings.Repeat("x", n-len(l)+2)+`"`, 1)
}

const capped = `,"max_tokens":100`

func newBatchHandler(files api.FileStore, b *fakeBatches, ownMax int) http.Handler {
	return api.New(api.Options{
		Router: router.New(nil, time.Second, router.BreakerConfig{Threshold: 1, Cooldown: time.Minute}),
		Keys: keys{
			testKey:       {ID: 7, Limits: store.Limits{BatchMaxTokensPerLine: ownMax}},
			"llmux_outra": {ID: 8},
		},
		Files: files, Batches: b, BatchLines: b, BatchLimits: api.BatchLimits{LinesPerDay: 5000, MaxTokensPerLine: 100},
	}).Handler()
}

// postBatch grava content como arquivo da chave 7 (limite de 100 tokens por linha,
// próprio se ownMax > 0) e cria um lote com ele.
func postBatch(t *testing.T, b *fakeBatches, content, request string, ownMax int) *httptest.ResponseRecorder {
	t.Helper()
	files := newFakeFiles()
	f, err := files.CreateFile(t.Context(), 7, "l.jsonl", "batch", []byte(content))
	if err != nil {
		t.Fatal(err)
	}
	h := newBatchHandler(files, b, ownMax)
	key := testKey
	if request == "outra chave" {
		key, request = "llmux_outra", ""
	}
	if request == "" {
		request = `{"input_file_id":"FILE","endpoint":"/v1/chat/completions","completion_window":"24h"}`
	}
	return do(t, h, http.MethodPost, "/v1/batches", key, bytes.NewBufferString(strings.Replace(request, "FILE", f.ID, 1)), "application/json")
}

// Verifica que as linhas chegam ao store na ordem do arquivo e com o corpo como veio,
// e que os padrões da config acompanham o pedido.
func TestCriaLoteComAsLinhasNaOrdem(t *testing.T) {
	b := &fakeBatches{}
	rec := postBatch(t, b, line("z", capped)+"\r\n\n"+line("a", `,"max_completion_tokens":7`)+"\n", "", 0)
	if rec.Code != http.StatusOK || len(b.created) != 1 {
		t.Fatalf("status %d, corpo %s", rec.Code, rec.Body)
	}
	if b.published != 2 || len(b.failed) != 0 {
		t.Errorf("publicadas = %d, falhos = %v", b.published, b.failed)
	}
	n := b.created[0]
	if len(n.Lines) != 2 || n.Lines[0].CustomID != "z" || n.Lines[1].CustomID != "a" || n.DefaultLinesPerDay != 5000 {
		t.Errorf("lote = %+v", n)
	}
	if want := `{"model":"fast","messages":[{"role":"user","content":"oi"}],"max_tokens":100}`; string(n.Lines[0].Body) != want {
		t.Errorf("body = %s, want %s", n.Lines[0].Body, want)
	}
	var out struct {
		Object        string
		Status        string
		ExpiresAt     int64               `json:"expires_at"`
		RequestCounts struct{ Total int } `json:"request_counts"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil || out.Object != "batch" || out.Status != "in_progress" || out.ExpiresAt != 200 || out.RequestCounts.Total != 2 {
		t.Errorf("resposta = (%+v, %v)", out, err)
	}
}

// Verifica o que torna a cota em linhas um teto de saída: nenhuma linha sem limite de
// tokens, ou acima do da chave, é aceita. Uma linha ruim recusa o lote inteiro.
func TestLoteRecusado(t *testing.T) {
	many := strings.Builder{}
	for i := range 1001 {
		many.WriteString(line(fmt.Sprint(i), capped) + "\n")
	}
	ok := line("a", capped)
	tests := []struct {
		name, content, request string
		ownMax                 int
		wantStatus             int
		want                   string
	}{
		{name: "sem max_tokens", content: ok + "\n" + line("b", ""), want: "linha 2: max_tokens"},
		{name: "max_tokens zero", content: line("a", `,"max_tokens":0`), want: "obrigatório em lote"},
		{name: "max_tokens negativo", content: line("a", `,"max_tokens":-1`), want: "negativo"},
		{name: "um acima do padrão", content: line("a", `,"max_tokens":101`), want: "limite da chave por linha, 100"},
		{name: "acima do limite próprio", content: line("a", `,"max_tokens":51`), ownMax: 50, want: "limite da chave por linha, 50"},
		// O provedor recebe max_completion_tokens, então é ele que precisa caber.
		{name: "max_completion_tokens acima", content: line("a", `,"max_tokens":10,"max_completion_tokens":101`), want: "limite da chave"},
		{name: "custom_id repetido", content: ok + "\n" + ok, want: "repetido"},
		{name: "sem custom_id", content: line("", capped), want: "custom_id é obrigatório"},
		{name: "custom_id com nulo", content: strings.Replace(ok, `"a"`, `"a\u0000"`, 1), want: "nulo"},
		{name: "JSON quebrado", content: ok + "\n{", want: "linha 2"},
		{name: "um byte acima de 64 KB", content: lineOfSize(64<<10 + 1), want: "linha 1: passa de 65536 bytes"},
		{name: "streaming", content: line("a", capped+`,"stream":true`), want: "stream"},
		{name: "método errado", content: strings.Replace(ok, "POST", "GET", 1), want: "method"},
		{name: "url errada", content: strings.Replace(ok, "/v1/chat/completions", "/v1/embeddings", 1), want: "url"},
		{name: "sem body", content: `{"custom_id":"a","method":"POST","url":"/v1/chat/completions"}`, want: "body"},
		{name: "só linhas em branco", content: "\n \n", want: "não tem linhas"},
		{name: "1001 linhas", content: many.String(), want: "1000"},
		{name: "endpoint errado", content: ok, request: `{"input_file_id":"FILE","endpoint":"/v1/embeddings","completion_window":"24h"}`, want: "endpoint"},
		{name: "janela errada", content: ok, request: `{"input_file_id":"FILE","endpoint":"/v1/chat/completions","completion_window":"1h"}`, want: "completion_window"},
		{name: "arquivo de outra chave", content: ok, request: "outra chave", wantStatus: http.StatusNotFound, want: "não encontrado"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.wantStatus == 0 {
				tt.wantStatus = http.StatusBadRequest
			}
			b := &fakeBatches{}
			rec := postBatch(t, b, tt.content, tt.request, tt.ownMax)
			if rec.Code != tt.wantStatus || !strings.Contains(rec.Body.String(), tt.want) {
				t.Errorf("resposta = (%d, %s), want (%d, ...%s...)", rec.Code, rec.Body, tt.wantStatus, tt.want)
			}
			if len(b.created) != 0 {
				t.Error("um lote recusado foi criado")
			}
		})
	}
	t.Run("exatamente 64 KB passa", func(t *testing.T) {
		if rec := postBatch(t, &fakeBatches{}, lineOfSize(64<<10), "", 0); rec.Code != http.StatusOK {
			t.Errorf("status = %d, corpo %s", rec.Code, rec.Body)
		}
	})
	t.Run("limite próprio acima do padrão passa", func(t *testing.T) {
		if rec := postBatch(t, &fakeBatches{}, line("a", `,"max_tokens":101`), "", 200); rec.Code != http.StatusOK {
			t.Errorf("status = %d, corpo %s", rec.Code, rec.Body)
		}
	})
}

// Verifica que quem bate na cota recebe os números e o motivo de os cancelados
// contarem, e que o SDK não repete à toa.
func TestCotaExcedidaExplicaOMotivo(t *testing.T) {
	rec := postBatch(t, &fakeBatches{err: &store.QuotaError{Limit: 10, Used: 6, Requested: 5}}, line("a", capped), "", 0)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("X-Should-Retry") != "false" {
		t.Errorf("status = %d, X-Should-Retry = %q", rec.Code, rec.Header().Get("X-Should-Retry"))
	}
	for _, want := range []string{"limite 10, já usadas 6, este lote pede 5", "00:00 UTC", "cancelados continuam contando", "criar e cancelar"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("corpo sem %q: %s", want, rec.Body)
		}
	}
}

// Verifica o broker fora: o cliente recebe um 503, que ele pode repetir, e o lote fica
// falho, para o worker pular as linhas que tenham chegado à fila.
func TestFalhaAoPublicarFalhaOLote(t *testing.T) {
	b := &fakeBatches{publish: func(context.Context) error { return errors.New("broker fora") }}
	rec := postBatch(t, b, line("a", capped), "", 0)
	if rec.Code != http.StatusServiceUnavailable || len(b.failed) != 1 || b.failed[0] != "batch_1" {
		t.Errorf("resposta = (%d, %s), falhos = %v", rec.Code, rec.Body, b.failed)
	}
}

// Verifica que desconectar no meio da publicação não falha o lote. Um lote falho não
// conta na cota: criar e desconectar em laço teria linhas processadas sem limite, o
// mesmo furo de criar e cancelar.
func TestDesconectarNaoFalhaOLote(t *testing.T) {
	ctx, disconnect := context.WithCancel(t.Context())
	b := &fakeBatches{publish: func(pubCtx context.Context) error {
		disconnect()
		if _, ok := pubCtx.Deadline(); !ok {
			t.Error("a publicação está sem prazo")
		}
		return pubCtx.Err()
	}}
	files := newFakeFiles()
	f, err := files.CreateFile(ctx, 7, "l.jsonl", "batch", []byte(line("a", capped)))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/batches",
		strings.NewReader(`{"input_file_id":"`+f.ID+`","endpoint":"/v1/chat/completions","completion_window":"24h"}`))
	req.Header.Set("Authorization", "Bearer "+testKey)
	newBatchHandler(files, b, 0).ServeHTTP(httptest.NewRecorder(), req)
	if b.published != 1 || len(b.failed) != 0 {
		t.Errorf("publicadas = %d, falhos = %v, want 1 e nenhum", b.published, b.failed)
	}
}

// Verifica a consulta e o cancelamento: o dono vê as contagens, outra chave recebe o
// mesmo 404 de um id inexistente, e um lote terminado é 400, e não um 409 que o SDK
// repetiria.
func TestConsultaECancelamentoDeLote(t *testing.T) {
	const get, cancel = "/v1/batches/batch_1", "/v1/batches/batch_1/cancel"
	tests := []struct {
		name, method, path, key string
		err                     error
		wantStatus              int
		want                    string
	}{
		{name: "consulta", method: http.MethodGet, path: get, key: testKey, wantStatus: 200, want: `"request_counts":{"total":5,"completed":3,"failed":1}`},
		{name: "cancela", method: http.MethodPost, path: cancel, key: testKey, wantStatus: 200, want: `"cancelling_at":300,"cancelled_at":null`},
		{name: "consulta de outra chave", method: http.MethodGet, path: get, key: "llmux_outra", wantStatus: 404},
		{name: "cancela de outra chave", method: http.MethodPost, path: cancel, key: "llmux_outra", wantStatus: 404},
		{name: "id inexistente", method: http.MethodGet, path: "/v1/batches/batch_x", key: testKey, wantStatus: 404},
		{name: "já terminou", method: http.MethodPost, path: cancel, key: testKey, err: store.ErrBatchFinished, wantStatus: 400, want: "já terminou"},
		{name: "banco fora", method: http.MethodGet, path: get, key: testKey, err: errors.New("x"), wantStatus: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(t, newBatchHandler(newFakeFiles(), &fakeBatches{err: tt.err}, 0), tt.method, tt.path, tt.key, nil, "")
			if rec.Code != tt.wantStatus || !strings.Contains(rec.Body.String(), tt.want) {
				t.Errorf("resposta = (%d, %s), want (%d, ...%s...)", rec.Code, rec.Body, tt.wantStatus, tt.want)
			}
		})
	}
}

// Verifica os dois arquivos de saída, byte a byte: a resposta entra como foi gravada, a
// falha vai para o arquivo de erros, e duas leituras são idênticas. Outra chave recebe
// 404, e o tamanho dos metadados é o do conteúdo.
func TestArquivosDeSaidaDoLote(t *testing.T) {
	b := &fakeBatches{
		batch: &store.Batch{ID: "batch_1", Status: "completed", TotalLines: 3, CompletedLines: 2, FailedLines: 1, CompletedAt: new(time.Unix(500, 0))},
		lines: map[string][]store.OutputLine{
			"completed": {{ID: "r0", CustomID: "z", Response: []byte(`{"z":1,"a":2}`)}, {ID: "r2", CustomID: "a", Response: []byte(`{}`)}},
			"failed":    {{ID: "r1", CustomID: "m", ErrorCode: "provider_rejected", ErrorMessage: "recusou"}},
		},
	}
	h := newBatchHandler(newFakeFiles(), b, 0)
	rec := do(t, h, http.MethodGet, "/v1/batches/batch_1", testKey, nil, "")
	if !strings.Contains(rec.Body.String(), `"output_file_id":"file-batch_output_1","error_file_id":"file-batch_error_1"`) {
		t.Errorf("lote = %s", rec.Body)
	}
	for id, want := range map[string]string{
		"file-batch_output_1": `{"id":"r0","custom_id":"z","response":{"status_code":200,"request_id":"r0","body":{"z":1,"a":2}},"error":null}
{"id":"r2","custom_id":"a","response":{"status_code":200,"request_id":"r2","body":{}},"error":null}
`,
		"file-batch_error_1": `{"id":"r1","custom_id":"m","response":null,"error":{"code":"provider_rejected","message":"recusou"}}
`,
	} {
		for range 2 {
			if rec := do(t, h, http.MethodGet, "/v1/files/"+id+"/content", testKey, nil, ""); rec.Code != 200 || rec.Body.String() != want {
				t.Errorf("%s = (%d, %s), want %s", id, rec.Code, rec.Body, want)
			}
		}
		rec := do(t, h, http.MethodGet, "/v1/files/"+id, testKey, nil, "")
		if !strings.Contains(rec.Body.String(), fmt.Sprintf(`"bytes":%d,"created_at":500`, len(want))) || !strings.Contains(rec.Body.String(), `"purpose":"batch_output"`) {
			t.Errorf("metadados de %s = %s", id, rec.Body)
		}
		for _, path := range []string{"/v1/files/" + id, "/v1/files/" + id + "/content"} {
			if rec := do(t, h, http.MethodGet, path, "llmux_outra", nil, ""); rec.Code != http.StatusNotFound {
				t.Errorf("GET %s pela outra chave = %d, want 404", path, rec.Code)
			}
		}
	}
}

// Verifica quando a saída existe: só com o lote terminado, quando as linhas não mudam
// mais. Antes disso, duas leituras do mesmo arquivo poderiam diferir.
func TestSaidaSoExisteComOLoteTerminado(t *testing.T) {
	at := new(time.Unix(1, 0))
	tests := []struct {
		batch               store.Batch
		wantOutput, wantErr bool
	}{
		{store.Batch{Status: "in_progress", CompletedLines: 1, FailedLines: 1}, false, false},
		{store.Batch{Status: "cancelling", CompletedLines: 1, FailedLines: 1}, false, false},
		{store.Batch{Status: "failed", CompletedLines: 1, FailedLines: 1}, false, false},
		{store.Batch{Status: "completed", CompletedLines: 1, CompletedAt: at}, true, false},
		{store.Batch{Status: "completed", FailedLines: 1, CompletedAt: at}, false, true},
		{store.Batch{Status: "cancelled", CompletedLines: 1, FailedLines: 1, CancelledAt: at}, true, true},
		{store.Batch{Status: "expired", CompletedLines: 1, FailedLines: 1, ExpiredAt: at}, true, true},
	}
	for _, tt := range tests {
		tt.batch.ID = "batch_1"
		h := newBatchHandler(newFakeFiles(), &fakeBatches{batch: &tt.batch}, 0)
		for id, want := range map[string]bool{"file-batch_output_1": tt.wantOutput, "file-batch_error_1": tt.wantErr} {
			rec := do(t, h, http.MethodGet, "/v1/files/"+id+"/content", testKey, nil, "")
			if (rec.Code == 200) != want || (!want && rec.Code != 404) {
				t.Errorf("%s com %+v: status %d, want existir %v", id, tt.batch, rec.Code, want)
			}
			if rec := do(t, h, http.MethodGet, "/v1/batches/batch_1", testKey, nil, ""); strings.Contains(rec.Body.String(), id) != want {
				t.Errorf("lote %s = %s, want citar %s: %v", tt.batch.Status, rec.Body, id, want)
			}
		}
	}
}
