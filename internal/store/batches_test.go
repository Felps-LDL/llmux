package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Felps-LDL/llmux/internal/store"
)

func newBatch(t *testing.T, keyID int64, lines, limit int) store.NewBatch {
	t.Helper()
	f, err := store.New(pool).CreateFile(t.Context(), keyID, "lote.jsonl", "batch", []byte("x"))
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	n := store.NewBatch{InputFileID: f.ID, Endpoint: "/v1/chat/completions", CompletionWindow: "24h", DefaultLinesPerDay: limit}
	for i := range lines {
		n.Lines = append(n.Lines, store.BatchLine{CustomID: fmt.Sprintf("c%d", i), Body: []byte(`{"z":1,"a":2}`)})
	}
	return n
}

func countRows(t *testing.T, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Verifica o limite exato, que um ">=" no lugar de ">" erraria por um, e que um lote
// recusado não deixa nada gravado. O cancelado conta, e a cota de uma chave não
// afeta a outra.
func TestCotaDiariaDeLinhas(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key, other := newKey(t), newKey(t)
	if b, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 6, 10)); err != nil || b.ExpiresAt.Sub(b.CreatedAt) != 24*time.Hour {
		t.Fatalf("CreateBatch = (%+v, %v)", b, err)
	}
	if _, err := pool.Exec(t.Context(), `UPDATE batches SET status = 'cancelled'`); err != nil {
		t.Fatal(err)
	}

	var quota *store.QuotaError
	_, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 5, 10))
	if !errors.As(err, &quota) || *quota != (store.QuotaError{Limit: 10, Used: 6, Requested: 5}) {
		t.Fatalf("erro = %v, want QuotaError{10, 6, 5}", err)
	}
	if b, l := countRows(t, "batches"), countRows(t, "batch_lines"); b != 1 || l != 6 {
		t.Errorf("gravados %d lotes e %d linhas, want 1 e 6", b, l)
	}
	if _, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 4, 10)); err != nil {
		t.Errorf("lote que completa a cota: %v", err)
	}
	if _, err := s.CreateBatch(t.Context(), other, newBatch(t, other, 10, 10)); err != nil {
		t.Errorf("lote de outra chave: %v", err)
	}
}

func TestCotaPropriaDaChaveVenceOPadrao(t *testing.T) {
	reset(t)
	s := store.New(pool)
	secret, key, err := s.CreateKey(t.Context(), "lote", store.Limits{BatchLinesPerDay: 2, BatchMaxTokensPerLine: 99})
	if err != nil {
		t.Fatal(err)
	}
	var quota *store.QuotaError
	if _, err := s.CreateBatch(t.Context(), key.ID, newBatch(t, key.ID, 3, 1000)); !errors.As(err, &quota) || quota.Limit != 2 {
		t.Errorf("erro = %v, want QuotaError com limite 2", err)
	}
	if got, err := s.LookupKey(t.Context(), secret); err != nil || got.Limits != key.Limits {
		t.Errorf("LookupKey = (%+v, %v), want %+v", got.Limits, err, key.Limits)
	}
}

// Verifica a corrida que a trava existe para impedir, sem depender de sorte: outra
// criação já travou a chave e gravou um lote que gasta a cota, mas ainda não confirmou.
// Esta precisa esperar e, depois, enxergar aquele lote. Várias goroutines criando ao
// mesmo tempo não serviram: o teste passava até sem a trava.
func TestLotesSimultaneosNaoPassamJuntosDaCota(t *testing.T) {
	reset(t)
	key := newKey(t)
	n := newBatch(t, key, 10, 10)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM api_keys WHERE id = $1 FOR NO KEY UPDATE`, key); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), `
		INSERT INTO batches (id, api_key_id, input_file_id, endpoint, completion_window, status, total_lines, expires_at)
		VALUES ('batch_outro', $1, $2, 'e', '24h', 'in_progress', 10, now())`, key, n.InputFileID); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := store.New(pool).CreateBatch(t.Context(), key, n)
		done <- err
	}()
	// Só confirma quando a criação estiver parada na trava.
	deadline := time.Now().Add(5 * time.Second)
	for waiting := 0; waiting == 0; time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-done:
			t.Fatalf("CreateBatch não esperou a trava: erro = %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("CreateBatch nem terminou nem esperou a trava")
		}
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	var quota *store.QuotaError
	if err := <-done; !errors.As(err, &quota) || quota.Used != 10 {
		t.Errorf("erro = %v, want QuotaError com 10 usadas", err)
	}
}

// Verifica que criar um lote não espera as gravações que referenciam a chave: todo
// INSERT em usage_events segura FOR KEY SHARE nela até o fim da transação.
func TestCriarLoteNaoEsperaAGravacaoDeUso(t *testing.T) {
	reset(t)
	key := newKey(t)
	n := newBatch(t, key, 1, 10)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM api_keys WHERE id = $1 FOR KEY SHARE`, key); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := store.New(pool).CreateBatch(ctx, key, n); err != nil {
		t.Errorf("CreateBatch com a chave referenciada por outra transação: %v", err)
	}
}

// Verifica as duas bordas do dia UTC, numa sessão com outro fuso: a 14 horas de
// distância, um dia calculado no fuso da sessão erra uma das bordas a qualquer hora.
func TestCotaRenovaNaViradaDoDiaUTC(t *testing.T) {
	reset(t)
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["timezone"] = "Pacific/Kiritimati"
	far, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer far.Close()
	s := store.New(far)

	for _, tt := range []struct {
		name, createdAt string
		wantQuota       bool
	}{
		{"primeiro instante do dia", `date_trunc('day', now(), 'UTC')`, true},
		{"último instante da véspera", `date_trunc('day', now(), 'UTC') - interval '1 microsecond'`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			key := newKey(t)
			if _, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 10, 10)); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(t.Context(), `UPDATE batches SET created_at = `+tt.createdAt+` WHERE api_key_id = $1`, key); err != nil {
				t.Fatal(err)
			}
			_, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 10, 10))
			var quota *store.QuotaError
			if errors.As(err, &quota) != tt.wantQuota || (!tt.wantQuota && err != nil) {
				t.Errorf("erro = %v, want cota excedida %v", err, tt.wantQuota)
			}
		})
	}
}

// Verifica que um lote que não pôde ser publicado devolve a cota: o 503 manda repetir,
// e as repetições gastariam a cota sem nada processado. E que falhar não atropela um
// cancelamento, que conta.
func TestLoteFalhoNaoContaNaCota(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key := newKey(t)
	b, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 10, 10))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.FailBatch(t.Context(), b.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetBatch(t.Context(), key, b.ID); err != nil || got.Status != "failed" || got.FailedAt == nil {
		t.Errorf("GetBatch = (%+v, %v), want failed", got, err)
	}
	b, err = s.CreateBatch(t.Context(), key, newBatch(t, key, 10, 10))
	if err != nil {
		t.Fatalf("lote depois do falho: %v", err)
	}
	if _, err := s.CancelBatch(t.Context(), key, b.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.FailBatch(t.Context(), b.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetBatch(t.Context(), key, b.ID); err != nil || got.Status != "cancelled" {
		t.Errorf("GetBatch = (%+v, %v), want cancelled", got, err)
	}
}

// Verifica as saídas do cancelamento: com uma linha em execução, o lote espera por ela;
// sem nenhuma, termina na hora. Repetir não muda nada, um lote terminado não volta
// atrás, e outra chave não o alcança.
func TestCancelarLote(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key, other := newKey(t), newKey(t)
	create := func() string {
		t.Helper()
		b, err := s.CreateBatch(t.Context(), key, newBatch(t, key, 3, 1000))
		if err != nil {
			t.Fatal(err)
		}
		return b.ID
	}
	set := func(query, id string) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), query, id); err != nil {
			t.Fatal(err)
		}
	}

	idle := create()
	if _, err := s.CancelBatch(t.Context(), other, idle); !errors.Is(err, store.ErrBatchNotFound) {
		t.Errorf("cancelar por outra chave: erro = %v", err)
	}
	// O erro não basta: o lote poderia ter sido cancelado antes de ele aparecer.
	if b, err := s.GetBatch(t.Context(), key, idle); err != nil || b.Status != "in_progress" {
		t.Errorf("depois da tentativa de outra chave = (%+v, %v), want in_progress", b, err)
	}
	if _, err := s.GetBatch(t.Context(), other, idle); !errors.Is(err, store.ErrBatchNotFound) {
		t.Errorf("consultar por outra chave: erro = %v", err)
	}
	first, err := s.CancelBatch(t.Context(), key, idle)
	if err != nil || first.Status != "cancelled" || first.CancelledAt == nil {
		t.Errorf("sem linhas em execução = (%+v, %v), want cancelled", first, err)
	}
	if again, err := s.CancelBatch(t.Context(), key, idle); err != nil || !again.CancelledAt.Equal(*first.CancelledAt) {
		t.Errorf("cancelar de novo = (%+v, %v), want o mesmo lote", again, err)
	}

	busy := create()
	set(`UPDATE batch_lines SET status = (ARRAY['running','completed','failed'])[line_index + 1] WHERE batch_id = $1`, busy)
	b, err := s.CancelBatch(t.Context(), key, busy)
	if err != nil || b.Status != "cancelling" || b.CancelledAt != nil || b.CompletedLines != 1 || b.FailedLines != 1 {
		t.Errorf("com uma linha em execução = (%+v, %v), want cancelling com 1 e 1", b, err)
	}

	finished := create()
	set(`UPDATE batches SET status = 'completed' WHERE id = $1`, finished)
	if _, err := s.CancelBatch(t.Context(), key, finished); !errors.Is(err, store.ErrBatchFinished) {
		t.Errorf("lote terminado: erro = %v, want ErrBatchFinished", err)
	}
}
