package store_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/usage"
)

func newEvent(keyID int64) usage.Event {
	return usage.Event{
		Version:          usage.EventVersion,
		ID:               usage.NewEventID(),
		CreatedAt:        time.Now().UTC().Truncate(time.Microsecond),
		RequestID:        "req-1",
		APIKeyID:         keyID,
		LogicalModel:     "fast",
		Provider:         "ollama",
		Model:            "llama3.2",
		PromptTokens:     30,
		CompletionTokens: 5,
		CostPicodollars:  1234,
	}
}

func newKey(t *testing.T) int64 {
	t.Helper()
	_, key, err := store.New(pool).CreateKey(t.Context(), "uso", store.Limits{})
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	return key.ID
}

// Verifica a idempotência, que é o que a entrega "pelo menos uma vez" do ADR 0006
// exige: o worker pode receber o mesmo evento duas vezes (gravou e morreu antes do
// ack), e o custo não pode ser contado em dobro. A segunda gravação precisa não
// fazer nada, e dizer isso, para o worker contar as repetições.
func TestRecordUsageGravaCadaEventoUmaVez(t *testing.T) {
	reset(t)
	s := store.New(pool)
	e := newEvent(newKey(t))

	for i, want := range []bool{true, false} {
		isNew, err := s.RecordUsage(t.Context(), e)
		if err != nil {
			t.Fatalf("gravação %d: %v", i+1, err)
		}
		if isNew != want {
			t.Errorf("gravação %d: novo = %v, want %v", i+1, isNew, want)
		}
	}

	var n int
	var cost int64
	var createdAt time.Time
	if err := pool.QueryRow(t.Context(), `SELECT count(*), max(cost_picodollars), max(created_at) FROM usage_events`).Scan(&n, &cost, &createdAt); err != nil {
		t.Fatalf("lendo: %v", err)
	}
	if n != 1 || cost != 1234 {
		t.Errorf("linhas = %d, custo = %d, want 1 linha de 1234", n, cost)
	}
	// A hora gravada é a do gateway, e não a da gravação: é a chave do particionamento.
	if !createdAt.Equal(e.CreatedAt) {
		t.Errorf("created_at = %v, want o do evento (%v)", createdAt, e.CreatedAt)
	}
}

// Um evento que o banco recusa pelo conteúdo precisa sair com ErrInvalidUsage: é o
// que diz ao worker para mandá-lo à dead-letter. Um erro genérico o faria tentar de
// novo para sempre, como se o banco estivesse fora do ar.
func TestRecordUsageClassificaEventoInvalido(t *testing.T) {
	reset(t)
	key := newKey(t)
	negative := newEvent(key)
	negative.PromptTokens = -1

	for name, e := range map[string]usage.Event{"chave inexistente": newEvent(999), "tokens negativos": negative} {
		t.Run(name, func(t *testing.T) {
			if _, err := store.New(pool).RecordUsage(t.Context(), e); !errors.Is(err, store.ErrInvalidUsage) {
				t.Errorf("erro = %v, want %v", err, store.ErrInvalidUsage)
			}
		})
	}
}

// O banco fora do ar não é um evento inválido: o erro não pode ter ErrInvalidUsage,
// senão o worker mandaria eventos bons para a dead-letter numa queda do Postgres.
func TestRecordUsageNaoClassificaFalhaDeConexaoComoInvalida(t *testing.T) {
	reset(t)
	e := newEvent(newKey(t))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.New(pool).RecordUsage(ctx, e)
	if err == nil || errors.Is(err, store.ErrInvalidUsage) {
		t.Errorf("erro = %v, want um erro que não seja %v", err, store.ErrInvalidUsage)
	}
}

func outboxIDs(t *testing.T) []string {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT event_id FROM usage_outbox ORDER BY event_id`)
	if err != nil {
		t.Fatalf("lendo a contingência: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("lendo a contingência: %v", err)
		}
		ids = append(ids, id)
	}
	return ids
}

// Verifica a regra central da drenagem: só sai da contingência o que o broker
// confirmou. Se o broker confirma dois de três e cai, o terceiro precisa continuar
// na tabela, senão ele seria perdido no caminho que existe para não perder nada.
func TestDrainUsageApagaSoOQueFoiConfirmado(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key := newKey(t)
	events := []usage.Event{newEvent(key), newEvent(key), newEvent(key)}
	if err := s.SpillUsage(t.Context(), events); err != nil {
		t.Fatalf("SpillUsage: %v", err)
	}

	var published []usage.Event
	drained, err := s.DrainUsage(t.Context(), 10, func(_ context.Context, evs []usage.Event) ([]string, error) {
		published = evs
		return []string{evs[0].ID, evs[1].ID}, errors.New("broker caiu no meio")
	})
	if err == nil || drained != 2 {
		t.Fatalf("DrainUsage = (%d, %v), want 2 drenados e o erro do broker", drained, err)
	}
	// O evento volta da tabela como foi derramado, para ser republicado igual.
	if len(published) != 3 || published[0] != events[0] {
		t.Errorf("publicados = %+v, want os 3 eventos intactos", published)
	}
	if left := outboxIDs(t); len(left) != 1 || left[0] != published[2].ID {
		t.Errorf("restou na contingência %v, want só %s", left, published[2].ID)
	}
}

func TestSpillUsageNaoDuplicaOMesmoEvento(t *testing.T) {
	reset(t)
	s := store.New(pool)
	e := newEvent(newKey(t))
	for range 2 {
		if err := s.SpillUsage(t.Context(), []usage.Event{e}); err != nil {
			t.Fatalf("SpillUsage: %v", err)
		}
	}
	if ids := outboxIDs(t); len(ids) != 1 {
		t.Errorf("linhas na contingência = %d, want 1", len(ids))
	}
}

// Verifica o SKIP LOCKED, que só aparece com duas réplicas drenando ao mesmo tempo.
// A réplica A pega um lote e fica presa esperando o broker. A réplica B precisa pegar
// as outras linhas e terminar enquanto A ainda espera. Sem o FOR UPDATE, B pegaria as
// mesmas linhas, e os eventos seriam publicados duas vezes; sem o SKIP LOCKED, B
// ficaria esperando A terminar, e a drenagem não andaria em paralelo.
func TestDrainUsageEntreReplicasPegaLinhasDiferentesSemEsperar(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key := newKey(t)
	var events []usage.Event
	for range 10 {
		events = append(events, newEvent(key))
	}
	if err := s.SpillUsage(t.Context(), events); err != nil {
		t.Fatalf("SpillUsage: %v", err)
	}

	confirmAll := func(evs []usage.Event) []string {
		ids := make([]string, len(evs))
		for i, e := range evs {
			ids[i] = e.ID
		}
		return ids
	}

	var mu sync.Mutex
	var seenA, seenB []string
	aHolding, releaseA := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = s.DrainUsage(t.Context(), 5, func(_ context.Context, evs []usage.Event) ([]string, error) {
			mu.Lock()
			seenA = confirmAll(evs)
			mu.Unlock()
			close(aHolding)
			<-releaseA
			return confirmAll(evs), nil
		})
	})
	<-aHolding

	// B tem um prazo: sem o SKIP LOCKED, ela esperaria A para sempre.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, errB := s.DrainUsage(ctx, 5, func(_ context.Context, evs []usage.Event) ([]string, error) {
		seenB = confirmAll(evs)
		return seenB, nil
	})
	close(releaseA)
	wg.Wait()

	if errB != nil {
		t.Fatalf("a réplica B não drenou enquanto A estava presa: %v", errB)
	}
	if len(seenA) != 5 || len(seenB) != 5 {
		t.Fatalf("A pegou %d e B pegou %d, want 5 cada", len(seenA), len(seenB))
	}
	for _, id := range seenB {
		if slices.Contains(seenA, id) {
			t.Errorf("o evento %s foi pego pelas duas réplicas", id)
		}
	}
	if left := outboxIDs(t); len(left) != 0 {
		t.Errorf("restaram %d na contingência, want 0", len(left))
	}
}

func TestOutboxDepthContaAContingencia(t *testing.T) {
	reset(t)
	s := store.New(pool)
	key := newKey(t)
	if err := s.SpillUsage(t.Context(), []usage.Event{newEvent(key), newEvent(key)}); err != nil {
		t.Fatalf("SpillUsage: %v", err)
	}
	if n, err := s.OutboxDepth(t.Context()); err != nil || n != 2 {
		t.Errorf("OutboxDepth = (%d, %v), want 2", n, err)
	}
}
