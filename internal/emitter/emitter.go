// Package emitter tira os eventos de uso do caminho crítico do pedido: um buffer em
// memória, um publicador com confirmação e a contingência no Postgres (ADR 0006).
package emitter

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/Felps-LDL/llmux/internal/store"
	"github.com/Felps-LDL/llmux/internal/telemetry"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// Publisher publica eventos e devolve os ids confirmados pelo broker.
type Publisher interface {
	Publish(ctx context.Context, events []usage.Event) ([]string, error)
}

// Contingency guarda os eventos que não chegaram ao broker, e os devolve depois.
type Contingency interface {
	SpillUsage(ctx context.Context, events []usage.Event) error
	DrainUsage(ctx context.Context, limit int, publish store.PublishFunc) (int, error)
}

// Options são os tamanhos e prazos do emissor. Os padrões estão em DefaultOptions;
// os testes os encurtam para não esperar segundos.
type Options struct {
	// BufferSize é quantos eventos cabem na memória antes de irem para a contingência.
	// Maior segura uma queda mais longa sem tocar no banco, e perde mais numa morte
	// abrupta.
	BufferSize int
	BatchSize  int
	// FlushInterval é o máximo que um lote incompleto espera antes de ser publicado.
	FlushInterval time.Duration
	// A espera entre novas tentativas dobra a cada falha, de MinBackoff a MaxBackoff.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// DrainInterval é a frequência com que a contingência é drenada, com o broker bom.
	DrainInterval time.Duration
	// ShutdownPublish e ShutdownSpill são as etapas 2 e 3 do desligamento (ADR 0006).
	// SpillTimeout vale também para o derrame com o buffer cheio.
	ShutdownPublish time.Duration
	SpillTimeout    time.Duration
}

// DefaultOptions são os valores do ADR 0006. 10.000 eventos de algumas centenas de
// bytes são poucos MB, e seguram uns 100 s de queda a 100 pedidos por segundo.
func DefaultOptions() Options {
	return Options{
		BufferSize:      10_000,
		BatchSize:       256,
		FlushInterval:   200 * time.Millisecond,
		MinBackoff:      100 * time.Millisecond,
		MaxBackoff:      5 * time.Second,
		DrainInterval:   10 * time.Second,
		ShutdownPublish: 10 * time.Second,
		SpillTimeout:    5 * time.Second,
	}
}

// Emitter recebe eventos dos pedidos e os entrega ao broker em segundo plano.
type Emitter struct {
	pub     Publisher
	cont    Contingency
	metrics *telemetry.Metrics
	opts    Options

	buf       chan usage.Event
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once

	// closed impede um evento de entrar no buffer depois que o desligamento o esvaziou:
	// ninguém mais o leria, e ele se perderia sem nem ser contado. Os Emit seguram a
	// trava de leitura, e rodam juntos; só o desligamento os bloqueia, por um instante.
	mu     sync.RWMutex
	closed bool
}

// New cria um Emitter. Run precisa ser chamado numa goroutine própria.
func New(pub Publisher, cont Contingency, metrics *telemetry.Metrics, opts Options) *Emitter {
	return &Emitter{
		pub:     pub,
		cont:    cont,
		metrics: metrics,
		opts:    opts,
		buf:     make(chan usage.Event, opts.BufferSize),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
}

// Emit entrega um evento sem bloquear o pedido. Com o buffer cheio, o broker está fora
// ou lento demais, e o evento vai direto para a contingência. Isso acontece dentro do
// pedido, mas depois de a resposta ter saído: o cliente não espera por ele.
func (e *Emitter) Emit(ev usage.Event) {
	e.mu.RLock()
	if !e.closed {
		select {
		case e.buf <- ev:
			e.mu.RUnlock()
			return
		default:
		}
	}
	e.mu.RUnlock()
	e.spill([]usage.Event{ev})
}

// Run é o laço do publicador. É a única goroutine que usa o Publisher, que não aceita
// uso concorrente: a publicação e a drenagem acontecem aqui, uma de cada vez.
func (e *Emitter) Run() {
	defer close(e.done)

	flush := time.NewTicker(e.opts.FlushInterval)
	defer flush.Stop()
	drain := time.NewTicker(e.opts.DrainInterval)
	defer drain.Stop()

	var pending []usage.Event
	var retry <-chan time.Time // não nil enquanto um lote espera para tentar de novo
	backoff := time.Duration(0)

	for {
		// Um canal nil nunca fica pronto, o que desliga esse caso do select: com o lote
		// cheio, o laço para de tirar eventos do buffer, e o buffer enche até o Emit
		// derramar na contingência. Sem isso, o lote cresceria sem limite na memória.
		var in chan usage.Event
		if len(pending) < e.opts.BatchSize {
			in = e.buf
		}

		publishNow := false
		select {
		case <-e.stop:
			e.shutdown(pending)
			return
		case ev := <-in:
			pending = append(pending, ev)
			publishNow = len(pending) == e.opts.BatchSize && retry == nil
		case <-flush.C:
			publishNow = len(pending) > 0 && retry == nil
		case <-retry:
			retry, publishNow = nil, true
		case <-drain.C:
			// Só com o broker aparentemente bom: drenar com um lote esperando nova
			// tentativa só somaria falhas.
			if retry == nil {
				e.drainOnce()
			}
		}

		if publishNow {
			pending = e.publish(context.Background(), pending)
			if len(pending) == 0 {
				backoff = 0
				continue
			}
			backoff = min(max(2*backoff, e.opts.MinBackoff), e.opts.MaxBackoff)
			retry = time.After(backoff)
		}
	}
}

// publish publica os eventos e devolve os que o broker não confirmou.
func (e *Emitter) publish(ctx context.Context, events []usage.Event) []usage.Event {
	confirmed, err := e.pub.Publish(ctx, events)
	if err != nil {
		slog.Warn("publicando eventos de uso", "error", err, "confirmados", len(confirmed), "lote", len(events))
	}
	return slices.DeleteFunc(events, func(ev usage.Event) bool { return slices.Contains(confirmed, ev.ID) })
}

func (e *Emitter) drainOnce() {
	ctx, cancel := context.WithTimeout(context.Background(), e.opts.ShutdownPublish)
	defer cancel()
	if n, err := e.cont.DrainUsage(ctx, e.opts.BatchSize, e.pub.Publish); err != nil {
		slog.Warn("drenando a contingência", "error", err, "drenados", n)
	}
}

// spill grava na contingência. Se nem ela aceitar, os eventos estão perdidos: o
// broker e o Postgres estão fora ao mesmo tempo.
func (e *Emitter) spill(events []usage.Event) {
	if len(events) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), e.opts.SpillTimeout)
	defer cancel()
	if err := e.cont.SpillUsage(ctx, events); err != nil {
		slog.Error("eventos de uso perdidos", "error", err, "eventos", len(events))
		e.metrics.UsageLost(len(events))
		return
	}
	e.metrics.UsageSpilled(len(events))
}

// shutdown são as etapas 2 e 3 do desligamento: primeiro o broker, e só o que ele não
// confirmar vai para a contingência. Indo direto para a tabela, todo deploy passaria
// pelo caminho degradado, mesmo com o RabbitMQ saudável.
func (e *Emitter) shutdown(pending []usage.Event) {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	// Com closed ligado, nada novo entra: o que está no buffer é tudo o que resta.
	for len(e.buf) > 0 {
		pending = append(pending, <-e.buf)
	}

	deadline := time.Now().Add(e.opts.ShutdownPublish)
	backoff := e.opts.MinBackoff
	for len(pending) > 0 && time.Now().Before(deadline) {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		pending = e.publish(ctx, pending)
		cancel()
		if len(pending) > 0 {
			time.Sleep(min(backoff, time.Until(deadline)))
			backoff = min(2*backoff, e.opts.MaxBackoff)
		}
	}

	e.spill(pending)
}

// Close faz o desligamento e espera ele terminar. Deve ser chamado depois que o
// servidor HTTP parou; um Emit atrasado vai direto para a contingência.
func (e *Emitter) Close() {
	e.closeOnce.Do(func() { close(e.stop) })
	<-e.done
}
