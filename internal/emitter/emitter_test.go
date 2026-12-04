package emitter_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/emitter"
	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// fakePublisher confirma tudo enquanto up for true, e nada enquanto for false.
type fakePublisher struct {
	up atomic.Bool

	mu        sync.Mutex
	confirmed map[string]int // quantas vezes cada evento foi confirmado
}

func newPublisher(up bool) *fakePublisher {
	p := &fakePublisher{confirmed: map[string]int{}}
	p.up.Store(up)
	return p
}

func (p *fakePublisher) Publish(_ context.Context, events []usage.Event) ([]string, error) {
	if !p.up.Load() {
		return nil, errors.New("broker fora")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, len(events))
	for i, e := range events {
		ids[i] = e.ID
		p.confirmed[e.ID]++
	}
	return ids, nil
}

func (p *fakePublisher) times(id string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.confirmed[id]
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.confirmed)
}

// fakeContingency guarda os eventos derramados numa fatia, e falha se broken for true.
type fakeContingency struct {
	broken atomic.Bool

	mu      sync.Mutex
	spilled []usage.Event
	total   int // derramados desde o começo, mesmo os já drenados
}

func (c *fakeContingency) SpillUsage(_ context.Context, events []usage.Event) error {
	if c.broken.Load() {
		return errors.New("postgres fora")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spilled = append(c.spilled, events...)
	c.total += len(events)
	return nil
}

func (c *fakeContingency) DrainUsage(ctx context.Context, limit int, publish store.PublishFunc) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	batch := c.spilled[:min(limit, len(c.spilled))]
	if len(batch) == 0 {
		return 0, nil
	}
	confirmed, err := publish(ctx, batch)
	c.spilled = c.spilled[len(confirmed):]
	return len(confirmed), err
}

func (c *fakeContingency) state() (pending, total int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.spilled), c.total
}

// options encolhe os prazos do ADR para milissegundos.
func options() emitter.Options {
	return emitter.Options{
		BufferSize:      5,
		BatchSize:       3,
		FlushInterval:   5 * time.Millisecond,
		MinBackoff:      5 * time.Millisecond,
		MaxBackoff:      20 * time.Millisecond,
		DrainInterval:   20 * time.Millisecond,
		ShutdownPublish: 200 * time.Millisecond,
		SpillTimeout:    100 * time.Millisecond,
	}
}

func events(n int) []usage.Event {
	evs := make([]usage.Event, n)
	for i := range evs {
		evs[i] = usage.Event{Version: usage.EventVersion, ID: usage.NewEventID(), APIKeyID: 1}
	}
	return evs
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("esperando: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func scrape(t *testing.T, m *telemetry.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// Verifica o caminho normal: com o broker bom, todo evento chega a ele, e nada passa
// pela contingência. Se o caminho degradado aparecesse aqui, o Postgres receberia uma
// escrita por pedido, que é justamente o custo que o ADR 0006 evita.
func TestEmitterComBrokerBomPublicaTudoSemDerramar(t *testing.T) {
	pub, cont := newPublisher(true), &fakeContingency{}
	e := emitter.New(pub, cont, nil, options())
	go e.Run()

	for _, ev := range events(10) {
		e.Emit(ev)
		// O buffer de teste é pequeno: sem uma pausa, ele encheria antes de o laço
		// publicar, e o teste mediria o caminho degradado.
		time.Sleep(time.Millisecond)
	}
	eventually(t, "10 eventos confirmados", func() bool { return pub.count() == 10 })
	e.Close()

	if _, total := cont.state(); total != 0 {
		t.Errorf("derramados = %d, want 0", total)
	}
}

// Verifica o caminho degradado do começo ao fim, com o broker caindo e voltando:
// o que não cabe no buffer vai para a contingência na hora, e quando o broker volta,
// os eventos do buffer e os da contingência chegam a ele. Nenhum se perde.
func TestEmitterComBrokerForaDerramaEDrenaQuandoEleVolta(t *testing.T) {
	pub, cont := newPublisher(false), &fakeContingency{}
	m := telemetry.NewMetrics(nil)
	e := emitter.New(pub, cont, m, options())
	go e.Run()
	defer e.Close()

	evs := events(20)
	for _, ev := range evs {
		e.Emit(ev)
		// Espaçados, para o laço acompanhar: assim o que faz derramar é o limite do lote
		// parado, e não a velocidade dos Emit. Sem a pausa, o buffer encheria antes de
		// o laço ler, e o teste passaria mesmo com um lote sem limite.
		time.Sleep(2 * time.Millisecond)
	}
	// Cabem 5 no buffer e 3 no lote parado esperando nova tentativa: o resto derrama.
	eventually(t, "o derrame", func() bool { _, total := cont.state(); return total >= 12 })
	if !strings.Contains(scrape(t, m), "llm_usage_events_spilled_total") {
		t.Error("o derrame não apareceu nas métricas")
	}

	pub.up.Store(true)

	eventually(t, "os 20 eventos confirmados", func() bool { return pub.count() == 20 })
	eventually(t, "a contingência vazia", func() bool { pending, _ := cont.state(); return pending == 0 })
	for _, ev := range evs {
		if pub.times(ev.ID) == 0 {
			t.Errorf("o evento %s nunca chegou ao broker", ev.ID)
		}
	}
}

// O primeiro ajuste do ADR 0006: no desligamento, o buffer tenta o broker antes da
// contingência. Com o broker saudável, um deploy não pode escrever nada na tabela;
// senão o caminho degradado viraria rotina.
func TestEmitterNoDesligamentoComBrokerBomNaoDerrama(t *testing.T) {
	pub, cont := newPublisher(true), &fakeContingency{}
	opts := options()
	// Um flush lento garante que os eventos ainda estão no buffer quando o Close chega.
	opts.FlushInterval = time.Hour
	opts.BufferSize = 100
	opts.BatchSize = 100
	e := emitter.New(pub, cont, nil, opts)
	go e.Run()

	for _, ev := range events(8) {
		e.Emit(ev)
	}
	e.Close()

	if pub.count() != 8 {
		t.Errorf("confirmados no desligamento = %d, want 8", pub.count())
	}
	if _, total := cont.state(); total != 0 {
		t.Errorf("derramados = %d, want 0 (o broker estava saudável)", total)
	}
}

// Com o broker fora, o desligamento tenta por ShutdownPublish e derrama o resto. O
// prazo importa tanto quanto o derrame: no Kubernetes, o processo tem um período de
// graça antes do SIGKILL, e um desligamento sem fim perderia o buffer do mesmo jeito.
func TestEmitterNoDesligamentoComBrokerForaDerramaNoPrazo(t *testing.T) {
	pub, cont := newPublisher(false), &fakeContingency{}
	opts := options()
	opts.BufferSize = 100
	e := emitter.New(pub, cont, nil, opts)
	go e.Run()

	for _, ev := range events(4) {
		e.Emit(ev)
	}
	start := time.Now()
	e.Close()
	elapsed := time.Since(start)

	if _, total := cont.state(); total != 4 {
		t.Errorf("derramados = %d, want 4", total)
	}
	if elapsed > opts.ShutdownPublish+opts.SpillTimeout+200*time.Millisecond {
		t.Errorf("o desligamento levou %v, além do prazo", elapsed)
	}
}

// O pior caso do ADR: o broker e o Postgres fora juntos. Os eventos se perdem, e a
// perda precisa aparecer na métrica, que é o que um alerta olha.
func TestEmitterContaComoPerdidoQuandoNadaAceita(t *testing.T) {
	pub, cont := newPublisher(false), &fakeContingency{}
	cont.broken.Store(true)
	m := telemetry.NewMetrics(nil)
	opts := options()
	opts.BufferSize = 100
	e := emitter.New(pub, cont, m, opts)
	go e.Run()

	for _, ev := range events(4) {
		e.Emit(ev)
	}
	e.Close()

	if want := "llm_usage_events_lost_total 4"; !strings.Contains(scrape(t, m), want) {
		t.Errorf("/metrics sem %q", want)
	}
}

// Um evento emitido depois do desligamento não pode entrar no buffer, que ninguém
// mais lê: ele precisa ir direto para a contingência. É o caso determinístico da
// trava; o teste concorrente abaixo dificilmente cai exatamente nessa janela.
func TestEmitDepoisDoCloseVaiParaAContingencia(t *testing.T) {
	pub, cont := newPublisher(true), &fakeContingency{}
	e := emitter.New(pub, cont, nil, options())
	go e.Run()
	e.Close()

	e.Emit(events(1)[0])

	if _, total := cont.state(); total != 1 {
		t.Errorf("derramados = %d, want 1", total)
	}
}

// Verifica a trava do desligamento sob concorrência: pedidos ainda
// emitindo enquanto o Close esvazia o buffer. Todo evento precisa terminar no broker
// ou na contingência. Sem a trava, um evento que entrasse no buffer depois de ele ser
// esvaziado ficaria lá, e se perderia sem ser contado.
func TestEmitConcorrenteComOCloseNaoPerdeEvento(t *testing.T) {
	pub, cont := newPublisher(true), &fakeContingency{}
	opts := options()
	opts.BufferSize = 1000
	e := emitter.New(pub, cont, nil, opts)
	go e.Run()

	const goroutines, each = 20, 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			<-start
			for _, ev := range events(each) {
				e.Emit(ev)
			}
		})
	}
	close(start)
	time.Sleep(2 * time.Millisecond)
	e.Close()
	wg.Wait()

	_, spilled := cont.state()
	if got := pub.count() + spilled; got != goroutines*each {
		t.Errorf("confirmados + derramados = %d, want %d", got, goroutines*each)
	}
}
