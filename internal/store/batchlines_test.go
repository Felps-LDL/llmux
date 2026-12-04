package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Felps-LDL/llmux/internal/store"
)

var done = store.LineResult{Response: []byte(`{"z":1,"a":2}`)}

func createBatch(t *testing.T, key int64, lines int) string {
	t.Helper()
	b, err := store.New(pool).CreateBatch(t.Context(), key, newBatch(t, key, lines, 1000))
	if err != nil {
		t.Fatal(err)
	}
	return b.ID
}

func start(t *testing.T, batch string, line int) store.StartResult {
	t.Helper()
	res, err := store.New(pool).StartLine(t.Context(), batch, line)
	if err != nil {
		t.Fatalf("StartLine(%d): %v", line, err)
	}
	return res
}

func closeLine(t *testing.T, batch string, line int, r store.LineResult) {
	t.Helper()
	if err := store.New(pool).CloseLine(t.Context(), batch, line, r); err != nil {
		t.Fatalf("CloseLine(%d): %v", line, err)
	}
}

func exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

type lineRow struct {
	status, response, code string
	attempts, unclosed     int
}

func lineOf(t *testing.T, batch string, line int) (l lineRow) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `
		SELECT status, COALESCE(convert_from(response, 'UTF8'), ''), COALESCE(error_code, ''), attempts, unclosed_attempts
		FROM batch_lines WHERE batch_id = $1 AND line_index = $2`, batch, line,
	).Scan(&l.status, &l.response, &l.code, &l.attempts, &l.unclosed); err != nil {
		t.Fatal(err)
	}
	return l
}

func statusOf(t *testing.T, batch string) (status string) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT status FROM batches WHERE id = $1`, batch).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

// whileLocked roda op com outra transação segurando o lote, e só a confirma quando op
// estiver parada na trava. Sem a trava em op, o teste falha sempre, e não por sorte.
func whileLocked(t *testing.T, batch string, inTx func(tx pgx.Tx), op func() error) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM batches WHERE id = $1 FOR NO KEY UPDATE`, batch); err != nil {
		t.Fatal(err)
	}
	inTx(tx)

	result := make(chan error, 1)
	go func() { result <- op() }()
	deadline := time.Now().Add(5 * time.Second)
	for waiting := 0; waiting == 0; time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-result:
			t.Fatalf("não esperou a trava do lote: erro = %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("nem terminou nem esperou a trava")
		}
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// Verifica o caminho normal: a linha fica em execução antes de fechar, a resposta volta
// byte a byte (jsonb trocaria a ordem das chaves), e o lote só termina na última linha,
// com a que falhou contada.
func TestLoteTerminaNaUltimaLinha(t *testing.T) {
	reset(t)
	key := newKey(t)
	b := createBatch(t, key, 2)

	res := start(t, b, 0)
	if res.Unclosed || res.Line == nil || res.Line.CustomID != "c0" || res.Line.Attempt != 1 || res.Line.APIKeyID != key || len(res.Line.Body) == 0 {
		t.Fatalf("StartLine = %+v", res)
	}
	if l := lineOf(t, b, 0); l.status != "running" || l.attempts != 1 {
		t.Errorf("linha iniciada = %+v", l)
	}
	closeLine(t, b, 0, done)
	if l := lineOf(t, b, 0); l.status != "completed" || l.response != string(done.Response) {
		t.Errorf("linha fechada = %+v", l)
	}
	if s := statusOf(t, b); s != "in_progress" {
		t.Errorf("lote com uma linha pendente = %s", s)
	}
	// Uma mensagem repetida de uma linha fechada não a reabre.
	if res := start(t, b, 0); res.Line != nil || res.Unclosed {
		t.Errorf("linha já fechada = %+v, want nada a fazer", res)
	}

	start(t, b, 1)
	closeLine(t, b, 1, store.LineResult{ErrorCode: "x", ErrorMessage: "y"})
	got, err := store.New(pool).GetBatch(t.Context(), key, b)
	if err != nil || got.Status != "completed" || got.CompletedAt == nil || got.CompletedLines != 1 || got.FailedLines != 1 {
		t.Errorf("lote = (%+v, %v), want completed com 1 e 1", got, err)
	}
	if _, err := store.New(pool).StartLine(t.Context(), "batch_x", 0); !errors.Is(err, store.ErrBatchNotFound) {
		t.Errorf("lote inexistente: erro = %v", err)
	}
}

// Verifica o rastro da cobrança duplicada. Uma linha encontrada em execução conta; uma
// devolvida depois de uma falha conhecida, não, embora também seja outra tentativa. E
// as duas chamadas pagas ficam registradas, com o resultado da primeira a fechar.
func TestLinhaSemFechamentoContaComoPossivelCobrancaDupla(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key := newKey(t)
	b := createBatch(t, key, 1)

	start(t, b, 0)
	if err := s.ReleaseLine(t.Context(), b, 0, 1, true); err != nil {
		t.Fatal(err)
	}
	if res := start(t, b, 0); res.Unclosed || res.Line.Attempt != 2 {
		t.Errorf("depois de devolvida = %+v, want tentativa 2 sem rastro", res)
	}
	if res := start(t, b, 0); !res.Unclosed || res.Line.Attempt != 3 {
		t.Errorf("encontrada em execução = %+v, want tentativa 3 com rastro", res)
	}
	if l := lineOf(t, b, 0); l.attempts != 3 || l.unclosed != 1 {
		t.Errorf("linha = %+v, want 3 tentativas e 1 sem fechar", l)
	}

	// A tentativa 2 ainda estava viva: não pode devolver a linha que a 3 executa.
	if err := s.ReleaseLine(t.Context(), b, 0, 2, true); err != nil {
		t.Fatal(err)
	}
	if l := lineOf(t, b, 0); l.status != "running" {
		t.Errorf("a tentativa antiga devolveu a linha: %+v", l)
	}

	e2, e3 := newEvent(key), newEvent(key)
	closeLine(t, b, 0, store.LineResult{Response: []byte("dois"), Usage: &e2})
	closeLine(t, b, 0, store.LineResult{Response: []byte("três"), Usage: &e3})
	closeLine(t, b, 0, store.LineResult{Response: []byte("três"), Usage: &e3})
	if l := lineOf(t, b, 0); l.response != "dois" {
		t.Errorf("resposta = %q, want a da primeira a fechar", l.response)
	}
	if n := countRows(t, "usage_events"); n != 2 {
		t.Errorf("usos = %d, want 2: as duas chamadas foram pagas, e repetir a gravação não duplica", n)
	}
}

// Verifica o "os dois ou nenhum": um uso que o banco recusa não deixa a linha fechada.
func TestFechamentoEUsoSaoUmaTransacao(t *testing.T) {
	reset(t)
	b := createBatch(t, newKey(t), 1)
	start(t, b, 0)
	bad := newEvent(999999)
	if err := store.New(pool).CloseLine(t.Context(), b, 0, store.LineResult{Response: []byte("x"), Usage: &bad}); !errors.Is(err, store.ErrInvalidUsage) {
		t.Fatalf("erro = %v, want ErrInvalidUsage", err)
	}
	if l := lineOf(t, b, 0); l.status != "running" {
		t.Errorf("linha = %+v, want ainda em execução", l)
	}
}

// O outro lado: um fechamento que falha depois do uso não deixa o uso gravado. A
// restrição temporária faz falhar o último passo, o encerramento do lote.
func TestFechamentoQueFalhaNaoDeixaUso(t *testing.T) {
	reset(t)
	key := newKey(t)
	b := createBatch(t, key, 1)
	start(t, b, 0)
	exec(t, `ALTER TABLE batches ADD CONSTRAINT teste CHECK (status <> 'completed')`)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `ALTER TABLE batches DROP CONSTRAINT teste`) })

	e := newEvent(key)
	if err := store.New(pool).CloseLine(t.Context(), b, 0, store.LineResult{Response: []byte("x"), Usage: &e}); err == nil {
		t.Fatal("o fechamento deveria falhar")
	}
	if n, l := countRows(t, "usage_events"), lineOf(t, b, 0); n != 0 || l.status != "running" {
		t.Errorf("usos = %d, linha = %+v; want nada gravado", n, l)
	}
}

func TestDevolverSemContarDesfazATentativa(t *testing.T) {
	reset(t)
	b := createBatch(t, newKey(t), 1)
	start(t, b, 0)
	if err := store.New(pool).ReleaseLine(t.Context(), b, 0, 1, false); err != nil {
		t.Fatal(err)
	}
	if l := lineOf(t, b, 0); l.status != "pending" || l.attempts != 0 {
		t.Errorf("linha = %+v, want pending sem tentativas", l)
	}
}

// Verifica o cancelamento por linha: as mensagens já na fila não chegam ao provedor, e
// o lote termina quando a linha em execução fecha, é devolvida ou é encontrada órfã.
func TestCancelamentoEsperaSoAsLinhasEmExecucao(t *testing.T) {
	s := store.New(pool)
	for name, finish := range map[string]func(b string){
		"fecha":       func(b string) { closeLine(t, b, 0, done) },
		"é devolvida": func(b string) { _ = s.ReleaseLine(t.Context(), b, 0, 1, true) },
		"está órfã": func(b string) {
			if res := start(t, b, 0); res.Line != nil || !res.Unclosed {
				t.Errorf("linha órfã = %+v, want só o rastro", res)
			}
			if l := lineOf(t, b, 0); l.status != "failed" || l.code != "batch_cancelled" || l.unclosed != 1 {
				t.Errorf("linha órfã = %+v", l)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			reset(t)
			key := newKey(t)
			b := createBatch(t, key, 2)
			start(t, b, 0)
			if got, err := s.CancelBatch(t.Context(), key, b); err != nil || got.Status != "cancelling" {
				t.Fatalf("CancelBatch = (%+v, %v)", got, err)
			}
			if res := start(t, b, 1); res.Line != nil || res.Unclosed {
				t.Errorf("linha pendente de um lote cancelado = %+v, want nada a fazer", res)
			}
			// Continua pendente enquanto o lote espera pela que está em execução.
			if l := lineOf(t, b, 1); l.attempts != 0 || l.status != "pending" {
				t.Errorf("linha pulada = %+v", l)
			}
			finish(b)
			if got := statusOf(t, b); got != "cancelled" {
				t.Errorf("lote = %s, want cancelled", got)
			}
			if l := lineOf(t, b, 1); l.status != "failed" || l.code != "batch_cancelled" || l.unclosed != 0 {
				t.Errorf("linha que não começou = %+v, want failed batch_cancelled sem rastro", l)
			}
		})
	}
}

// As três corridas que a trava do lote impede.
func TestCorridasDoLote(t *testing.T) {
	s := store.New(pool)

	// Sem a trava, o cancelamento não veria a linha que está começando e daria por
	// cancelado um lote com uma chamada em andamento.
	t.Run("cancelar com uma linha começando", func(t *testing.T) {
		reset(t)
		key := newKey(t)
		b := createBatch(t, key, 1)
		whileLocked(t, b, func(tx pgx.Tx) {
			if _, err := tx.Exec(t.Context(), `UPDATE batch_lines SET status = 'running'`); err != nil {
				t.Fatal(err)
			}
		}, func() error { _, err := s.CancelBatch(t.Context(), key, b); return err })
		if got := statusOf(t, b); got != "cancelling" {
			t.Errorf("lote = %s, want cancelling", got)
		}
	})

	t.Run("começar uma linha com o lote sendo cancelado", func(t *testing.T) {
		reset(t)
		b := createBatch(t, newKey(t), 1)
		var res store.StartResult
		whileLocked(t, b, func(tx pgx.Tx) {
			if _, err := tx.Exec(t.Context(), `UPDATE batches SET status = 'cancelled'`); err != nil {
				t.Fatal(err)
			}
		}, func() (err error) { res, err = s.StartLine(t.Context(), b, 0); return err })
		if res.Line != nil {
			t.Error("a linha começou num lote cancelado")
		}
	})

	// Sem a trava, cada uma veria a outra em execução, e o lote nunca terminaria.
	t.Run("as duas últimas linhas fechando juntas", func(t *testing.T) {
		reset(t)
		b := createBatch(t, newKey(t), 2)
		start(t, b, 0)
		start(t, b, 1)
		whileLocked(t, b, func(tx pgx.Tx) {
			if _, err := tx.Exec(t.Context(), `UPDATE batch_lines SET status = 'completed' WHERE line_index = 0`); err != nil {
				t.Fatal(err)
			}
		}, func() error { return s.CloseLine(t.Context(), b, 1, done) })
		if got := statusOf(t, b); got != "completed" {
			t.Errorf("lote = %s, want completed", got)
		}
	})
}

// Verifica as duas formas de expirar: pela mensagem de uma linha e pela busca, que pega
// o lote sem mensagens. O que já fechou fica como está, e um resultado atrasado não
// muda a saída de um lote terminado, mas o custo dele é gravado.
func TestLoteVencidoExpira(t *testing.T) {
	s := store.New(pool)
	for name, expire := range map[string]func(b string){
		"pela mensagem": func(b string) {
			if res := start(t, b, 2); res.Line != nil {
				t.Error("uma linha começou num lote vencido")
			}
		},
		"pela busca": func(string) {
			if n, err := s.ExpireBatches(t.Context()); err != nil || n != 1 {
				t.Errorf("ExpireBatches = (%d, %v), want 1", n, err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			reset(t)
			key := newKey(t)
			b, fresh := createBatch(t, key, 3), createBatch(t, key, 1)
			start(t, b, 0)
			closeLine(t, b, 0, done)
			start(t, b, 1)
			exec(t, `UPDATE batches SET expires_at = now() WHERE id = $1`, b)

			expire(b)
			if got, err := s.GetBatch(t.Context(), key, b); err != nil || got.Status != "expired" || got.ExpiredAt == nil || got.CompletedLines != 1 || got.FailedLines != 2 {
				t.Errorf("lote = (%+v, %v), want expired com 1 e 2", got, err)
			}
			if l := lineOf(t, b, 1); l.code != "batch_expired" || l.unclosed != 1 {
				t.Errorf("linha em execução = %+v", l)
			}
			if l := lineOf(t, b, 2); l.code != "batch_expired" || l.unclosed != 0 {
				t.Errorf("linha pendente = %+v", l)
			}

			e := newEvent(key)
			closeLine(t, b, 1, store.LineResult{Response: []byte("tarde"), Usage: &e})
			if l := lineOf(t, b, 1); l.status != "failed" || l.response != "" {
				t.Errorf("um resultado atrasado mudou a linha: %+v", l)
			}
			if n := countRows(t, "usage_events"); n != 1 {
				t.Errorf("usos = %d, want 1", n)
			}
			if got := statusOf(t, fresh); got != "in_progress" {
				t.Errorf("lote dentro do prazo = %s", got)
			}
		})
	}

	t.Run("em cancelamento, com uma linha que nunca volta", func(t *testing.T) {
		reset(t)
		key := newKey(t)
		b := createBatch(t, key, 1)
		start(t, b, 0)
		if _, err := s.CancelBatch(t.Context(), key, b); err != nil {
			t.Fatal(err)
		}
		exec(t, `UPDATE batches SET expires_at = now()`)
		if _, err := s.ExpireBatches(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := statusOf(t, b); got != "cancelled" {
			t.Errorf("lote = %s, want cancelled", got)
		}
	})
}

// Verifica que a saída sai pelo índice de entrada, e nunca pela ordem de conclusão, e
// que só o dono a lê.
func TestSaidaNaOrdemDaEntrada(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key, other := newKey(t), newKey(t)
	b := createBatch(t, key, 12)
	for i := 11; i >= 0; i-- {
		start(t, b, i)
		r := done
		if i == 5 {
			r = store.LineResult{ErrorCode: "x", ErrorMessage: "y"}
		}
		closeLine(t, b, i, r)
	}
	lines, err := s.OutputLines(t.Context(), key, b, "completed")
	if err != nil || len(lines) != 11 {
		t.Fatalf("OutputLines = (%d, %v), want 11", len(lines), err)
	}
	want := []string{"c0", "c1", "c2", "c3", "c4", "c6", "c7", "c8", "c9", "c10", "c11"}
	for i, l := range lines {
		if l.CustomID != want[i] || string(l.Response) != string(done.Response) {
			t.Errorf("linha %d = %+v, want %s", i, l, want[i])
		}
	}
	failed, err := s.OutputLines(t.Context(), key, b, "failed")
	if err != nil || len(failed) != 1 || failed[0].CustomID != "c5" || failed[0].ErrorCode != "x" || failed[0].ErrorMessage != "y" {
		t.Errorf("falhas = (%+v, %v)", failed, err)
	}
	if got, err := s.OutputLines(t.Context(), other, b, "completed"); err != nil || len(got) != 0 {
		t.Errorf("outra chave = (%d linhas, %v), want nenhuma", len(got), err)
	}
}
