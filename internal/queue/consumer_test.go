package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/usage"
)

// recorder é um handler que guarda as chamadas e devolve o erro que fail decidir.
type recorder struct {
	mu    sync.Mutex
	calls []time.Time
	ids   []string
	fail  func(call int) error
}

func (r *recorder) handle(_ context.Context, e usage.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, time.Now())
	r.ids = append(r.ids, e.ID)
	if r.fail != nil {
		return r.fail(len(r.calls))
	}
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func fastOptions() queue.ConsumerOptions {
	return queue.ConsumerOptions{
		Prefetch: 10, MinRetry: 50 * time.Millisecond, MaxRetry: 200 * time.Millisecond,
		MinReconnect: 50 * time.Millisecond, MaxReconnect: 200 * time.Millisecond,
	}
}

// startConsumer roda o consumidor e devolve a função que o para e espera ele terminar.
// Ela também roda no fim do teste, senão o consumidor pegaria as mensagens do
// seguinte. Parar antes de conferir a fila importa: com o consumidor de pé, uma
// mensagem sem ack não aparece como pronta, e um consumidor que nunca desse ack
// passaria no teste.
func startConsumer(t *testing.T, h queue.Handler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- queue.NewConsumer(brokerURL, h, fastOptions()).Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Run: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func publishRaw(t *testing.T, ch *amqp.Channel, body []byte) {
	t.Helper()
	if err := ch.PublishWithContext(t.Context(), queue.UsageExchange, "", false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, MessageId: "raw", Body: body,
	}); err != nil {
		t.Fatalf("publicando: %v", err)
	}
}

func publishEvent(t *testing.T, ch *amqp.Channel, e usage.Event) {
	t.Helper()
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("codificando: %v", err)
	}
	publishRaw(t, ch, body)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("esperando: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// assertEmpty confirma que nenhuma mensagem aparece na fila por um tempo. Com o
// consumidor parado, uma mensagem sem ack volta para a fila, mas de forma assíncrona:
// contar logo depois do fim da conexão leria zero antes de ela voltar. Tentar pegar
// uma por 1,5 s não depende desse momento.
func assertEmpty(t *testing.T, ch *amqp.Channel, q, why string) {
	t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		d, ok, err := ch.Get(q, false)
		if err != nil {
			t.Fatalf("lendo %s: %v", q, err)
		}
		if ok {
			_ = d.Ack(false)
			t.Fatalf("apareceu uma mensagem em %s, want nenhuma (%s)", q, why)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// ready conta as mensagens prontas numa fila. As sem ack não entram na conta: com o
// consumidor parado, elas voltariam a ser prontas.
func ready(t *testing.T, ch *amqp.Channel, q string) int {
	t.Helper()
	info, err := ch.QueueDeclarePassive(q, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("lendo %s: %v", q, err)
	}
	return info.Messages
}

// Verifica o ack manual pelo caminho feliz: cada mensagem chega ao handler e, depois
// de processada, sai da fila. A conferência é feita com o consumidor parado: uma
// mensagem sem ack voltaria a ficar pronta, e o teste a veria.
func TestConsumidorDaAckDepoisDeProcessar(t *testing.T) {
	ch := channel(t)
	rec := &recorder{}
	stop := startConsumer(t, rec.handle)
	for range 3 {
		publishEvent(t, ch, newEvent())
	}
	waitFor(t, "as 3 mensagens processadas", func() bool { return rec.count() == 3 })
	stop()

	// Com o consumidor parado, uma mensagem sem ack teria voltado para a fila.
	assertEmpty(t, ch, queue.UsageQueue, "todas tinham ack")
	assertEmpty(t, ch, queue.DeadLetterQueue, "nenhuma era inválida")
}

// Verifica a primeira das três regras: o que nunca vai dar certo vai para a
// dead-letter na hora, sem novas tentativas. Para o JSON quebrado e a versão
// desconhecida, o handler nem é chamado: gravar um evento que o worker não sabe ler
// seria pior que não gravar. O erro permanente do handler (a chave que não existe)
// tem o mesmo destino.
func TestConsumidorMandaOQueNuncaVaiDarCertoParaADeadLetter(t *testing.T) {
	unknown := newEvent()
	unknown.Version = usage.EventVersion + 1
	tests := []struct {
		name      string
		body      func() []byte
		fail      func(int) error
		wantCalls int
	}{
		{name: "JSON quebrado", body: func() []byte { return []byte("{quebrado") }},
		{name: "versão desconhecida", body: func() []byte { b, _ := json.Marshal(unknown); return b }},
		{
			name:      "erro permanente",
			body:      func() []byte { b, _ := json.Marshal(newEvent()); return b },
			fail:      func(int) error { return queue.Permanent(errors.New("chave inexistente")) },
			wantCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch := channel(t)
			rec := &recorder{fail: tt.fail}
			startConsumer(t, rec.handle)

			publishRaw(t, ch, tt.body())

			waitFor(t, "a mensagem na dead-letter", func() bool { return ready(t, ch, queue.DeadLetterQueue) == 1 })
			if got := rec.count(); got != tt.wantCalls {
				t.Errorf("chamadas ao handler = %d, want %d", got, tt.wantCalls)
			}
		})
	}
}

// Verifica a segunda regra: o que ainda pode dar certo volta para a fila, depois de
// uma espera. O handler falha duas vezes, como um Postgres fora do ar, e grava na
// terceira. A mensagem não pode ir para a dead-letter, e as tentativas precisam ser
// espaçadas: sem a espera, o worker giraria em falso a toda velocidade.
func TestConsumidorDevolveFalhaTemporariaComEspera(t *testing.T) {
	ch := channel(t)
	rec := &recorder{fail: func(call int) error {
		if call <= 2 {
			return errors.New("postgres fora")
		}
		return nil
	}}
	stop := startConsumer(t, rec.handle)

	publishEvent(t, ch, newEvent())

	waitFor(t, "a terceira tentativa", func() bool { return rec.count() == 3 })
	stop()
	rec.mu.Lock()
	gap := rec.calls[2].Sub(rec.calls[0])
	rec.mu.Unlock()
	// 50 ms e depois 100 ms de espera, das opções de teste.
	if gap < 150*time.Millisecond {
		t.Errorf("as três tentativas levaram %v, want ao menos 150ms de espera", gap)
	}
	assertEmpty(t, ch, queue.UsageQueue, "gravada na terceira tentativa")
	assertEmpty(t, ch, queue.DeadLetterQueue, "a falha era temporária")
}

// O broker derrubou a conexão do worker. Ele precisa reconectar sozinho e continuar
// consumindo, senão a fila cresceria até alguém reiniciar o processo.
func TestConsumidorReconectaDepoisDeUmaQueda(t *testing.T) {
	ch := channel(t)
	rec := &recorder{}
	startConsumer(t, rec.handle)
	publishEvent(t, ch, newEvent())
	waitFor(t, "a primeira mensagem", func() bool { return rec.count() == 1 })

	if code, _, err := container.Exec(t.Context(), []string{"rabbitmqctl", "close_all_connections", "teste"}); err != nil || code != 0 {
		t.Fatalf("derrubando as conexões: código %d, erro %v", code, err)
	}
	ch = channel(t)
	publishEvent(t, ch, newEvent())

	waitFor(t, "a mensagem depois da queda", func() bool { return rec.count() >= 2 })
}
