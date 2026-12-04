package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"slices"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"

	"github.com/Felps-LDL/llmux/internal/queue"
	"github.com/Felps-LDL/llmux/internal/usage"
)

var (
	container *rabbitmq.RabbitMQContainer
	brokerURL string
)

// TestMain sobe um RabbitMQ para o pacote, com a mesma imagem do docker-compose.
func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	container, err = rabbitmq.Run(ctx, "rabbitmq:4.4-management-alpine")
	if err != nil {
		log.Fatalf("subindo o RabbitMQ: %v", err)
	}
	brokerURL, err = container.AmqpURL(ctx)
	if err != nil {
		log.Fatalf("lendo o endereço: %v", err)
	}

	code := m.Run()

	if err := testcontainers.TerminateContainer(container); err != nil {
		log.Printf("derrubando o RabbitMQ: %v", err)
	}
	os.Exit(code)
}

// channel abre um canal à parte, de quem inspeciona as filas nos testes, e as
// esvazia: os testes dividem o broker e não podem ver as mensagens dos outros.
func channel(t *testing.T) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(brokerURL)
	if err != nil {
		t.Fatalf("conectando: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("abrindo canal: %v", err)
	}
	if err := queue.DeclareTopology(ch); err != nil {
		t.Fatalf("DeclareTopology: %v", err)
	}
	for _, q := range queue.InspectedQueues {
		if _, err := ch.QueuePurge(q, false); err != nil {
			t.Fatalf("esvaziando %s: %v", q, err)
		}
	}
	return ch
}

func newEvent() usage.Event {
	return usage.Event{
		Version: usage.EventVersion, ID: usage.NewEventID(), CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
		APIKeyID: 1, LogicalModel: "fast", Provider: "ollama", Model: "llama3.2", PromptTokens: 3, CompletionTokens: 2,
	}
}

// get tira a próxima mensagem de uma fila, esperando um pouco: uma fila quorum pode
// levar alguns milissegundos para tornar visível uma mensagem já confirmada.
func get(t *testing.T, ch *amqp.Channel, q string) (amqp.Delivery, bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d, ok, err := ch.Get(q, false)
		if err != nil {
			t.Fatalf("lendo %s: %v", q, err)
		}
		if ok {
			return d, true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return amqp.Delivery{}, false
}

// Verifica a confirmação de publicação pelo caminho real: o publicador só diz que um
// evento foi entregue depois que o broker o gravou, e a mensagem precisa estar na
// fila como o worker vai lê-la: persistente, com o id do evento, e com o corpo igual
// ao evento. O MessageId importa porque é por ele que se reconhece uma reentrega.
func TestPublishConfirmaEDeixaNaFila(t *testing.T) {
	ch := channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	events := []usage.Event{newEvent(), newEvent(), newEvent()}

	confirmed, err := p.Publish(t.Context(), events)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(confirmed) != 3 {
		t.Fatalf("confirmados = %d, want 3", len(confirmed))
	}

	for range events {
		d, ok := get(t, ch, queue.UsageQueue)
		if !ok {
			t.Fatal("faltou mensagem na fila")
		}
		if d.DeliveryMode != amqp.Persistent {
			t.Errorf("DeliveryMode = %d, want persistente", d.DeliveryMode)
		}
		var got usage.Event
		if err := json.Unmarshal(d.Body, &got); err != nil {
			t.Fatalf("corpo: %v", err)
		}
		if got.ID != d.MessageId || !slices.Contains(confirmed, got.ID) {
			t.Errorf("mensagem %s/%s não corresponde a um evento confirmado", d.MessageId, got.ID)
		}
		_ = d.Ack(false)
	}
}

// Verifica a armadilha que o mandatory existe para pegar: o broker confirma até uma
// mensagem que não tinha fila para ir, e a joga fora. Sem a fila ligada à exchange,
// o publicador precisa dizer que nada foi entregue, senão um evento sumiria com o
// status de confirmado.
func TestPublishNaoConfirmaMensagemSemFila(t *testing.T) {
	ch := channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	// O publicador declara a topologia ao conectar, e religaria a fila: ele precisa já
	// estar conectado quando a fila for desligada.
	if _, err := p.Publish(t.Context(), []usage.Event{newEvent()}); err != nil {
		t.Fatalf("conectando: %v", err)
	}
	if err := ch.QueueUnbind(queue.UsageQueue, "", queue.UsageExchange, nil); err != nil {
		t.Fatalf("desligando a fila: %v", err)
	}
	t.Cleanup(func() { _ = ch.QueueBind(queue.UsageQueue, "", queue.UsageExchange, false, nil) })

	confirmed, err := p.Publish(t.Context(), []usage.Event{newEvent()})

	if !errors.Is(err, queue.ErrUnroutable) {
		t.Errorf("erro = %v, want %v", err, queue.ErrUnroutable)
	}
	if len(confirmed) != 0 {
		t.Errorf("confirmados = %v, want nenhum", confirmed)
	}
}

func TestPublishSemBrokerFalhaSemConfirmar(t *testing.T) {
	p := queue.NewPublisher("amqp://guest:guest@127.0.0.1:1/")

	confirmed, err := p.Publish(t.Context(), []usage.Event{newEvent()})

	if err == nil || len(confirmed) != 0 {
		t.Errorf("Publish = (%v, %v), want erro e nenhum confirmado", confirmed, err)
	}
}

// O broker derrubou a conexão (um restart, uma rede instável). O publicador não pode
// ficar preso num canal morto: a próxima publicação abre outra conexão sozinha.
func TestPublishReconectaDepoisDeUmaQueda(t *testing.T) {
	channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	if _, err := p.Publish(t.Context(), []usage.Event{newEvent()}); err != nil {
		t.Fatalf("primeira publicação: %v", err)
	}

	if code, _, err := container.Exec(t.Context(), []string{"rabbitmqctl", "close_all_connections", "teste"}); err != nil || code != 0 {
		t.Fatalf("derrubando as conexões: código %d, erro %v", code, err)
	}
	// O fechamento chega ao cliente de forma assíncrona.
	time.Sleep(time.Second)

	// Uma tentativa só: o publicador precisa perceber que o canal caiu e reconectar
	// antes de publicar. Aceitar novas tentativas esconderia uma publicação perdida
	// num canal morto, que no laço do gateway custaria uma espera inteira por queda.
	if _, err := p.Publish(t.Context(), []usage.Event{newEvent()}); err != nil {
		t.Errorf("a primeira publicação depois da queda falhou: %v", err)
	}
}

// Um lote maior que o canal de devoluções precisa ser quebrado em pedaços. Sem isso,
// uma devolução poderia ser descartada pelo cliente, e a mensagem sem destino
// pareceria confirmada.
func TestPublishLoteGrandeConfirmaTudo(t *testing.T) {
	ch := channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	events := make([]usage.Event, 600)
	for i := range events {
		events[i] = newEvent()
	}

	confirmed, err := p.Publish(t.Context(), events)
	if err != nil || len(confirmed) != 600 {
		t.Fatalf("Publish = (%d confirmados, %v), want 600", len(confirmed), err)
	}
	q, err := ch.QueueDeclarePassive(queue.UsageQueue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("lendo a fila: %v", err)
	}
	if q.Messages != 600 {
		t.Errorf("mensagens na fila = %d, want 600", q.Messages)
	}
}

// Verifica a dead-letter para a mensagem que o worker sabe que é inválida (um JSON
// quebrado, uma versão desconhecida): recusada sem requeue, ela vai direto para a
// dead-letter, onde fica para alguém examinar, em vez de travar o consumo.
func TestMensagemRecusadaSemRequeueVaiDiretoParaADeadLetter(t *testing.T) {
	ch := channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	e := newEvent()
	if _, err := p.Publish(t.Context(), []usage.Event{e}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	d, ok := get(t, ch, queue.UsageQueue)
	if !ok {
		t.Fatal("mensagem não chegou à fila")
	}
	_ = d.Nack(false, false)

	dl, ok := get(t, ch, queue.DeadLetterQueue)
	if !ok || dl.MessageId != e.ID {
		t.Fatalf("dead-letter = (%s, %v), want a mensagem %s", dl.MessageId, ok, e.ID)
	}
	if reason := dl.Headers["x-first-death-reason"]; reason != "rejected" {
		t.Errorf("motivo = %v, want rejected", reason)
	}
	_ = dl.Ack(false)
}

// Verifica o limite de entregas, que existe para a mensagem que derruba o worker:
// ele a pega e morre antes do ack, o canal fecha, e ela volta. Sem limite, ela
// derrubaria todo worker que a lesse, para sempre. Cada queda é simulada fechando a
// conexão com a mensagem ainda sem ack, que é o que o broker vê quando o processo
// morre.
func TestMensagemQueDerrubaOWorkerVaiParaADeadLetterNoLimite(t *testing.T) {
	ch := channel(t)
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	e := newEvent()
	if _, err := p.Publish(t.Context(), []usage.Event{e}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	quedas := 0
	for {
		conn, err := amqp.Dial(brokerURL)
		if err != nil {
			t.Fatalf("conectando: %v", err)
		}
		worker, err := conn.Channel()
		if err != nil {
			t.Fatalf("abrindo canal: %v", err)
		}
		_, ok := get(t, worker, queue.UsageQueue)
		_ = conn.Close()
		if !ok {
			break
		}
		quedas++
		if quedas > queue.DeliveryLimit+1 {
			t.Fatalf("a mensagem voltou depois de %d quedas, e o limite é %d", quedas, queue.DeliveryLimit)
		}
	}

	dl, ok := get(t, ch, queue.DeadLetterQueue)
	if !ok || dl.MessageId != e.ID {
		t.Fatalf("dead-letter = (%s, %v), want a mensagem %s", dl.MessageId, ok, e.ID)
	}
	if reason := dl.Headers["x-first-death-reason"]; reason != "delivery_limit" {
		t.Errorf("motivo = %v, want delivery_limit", reason)
	}
	_ = dl.Ack(false)
	// A primeira entrega não é reentrega: são o limite de reentregas mais uma.
	if quedas != queue.DeliveryLimit+1 {
		t.Errorf("quedas até a dead-letter = %d, want %d", quedas, queue.DeliveryLimit+1)
	}
}

// Verifica a leitura do tamanho das filas contra o broker de verdade, e que ela se
// recupera de uma queda: o medidor roda num laço sem fim, e um canal morto não pode
// deixá-lo cego para sempre.
func TestInspectorLeOTamanhoDasFilasEReconecta(t *testing.T) {
	channel(t) // declara e esvazia as filas: o teste conta mensagens exatas
	p := queue.NewPublisher(brokerURL)
	defer func() { _ = p.Close() }()
	if _, err := p.Publish(t.Context(), []usage.Event{newEvent(), newEvent(), newEvent()}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	insp := queue.NewInspector(brokerURL)
	defer func() { _ = insp.Close() }()

	read := func() map[string]int {
		t.Helper()
		var depths map[string]int
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			d, err := insp.Depths()
			if err == nil && d[queue.UsageQueue] == 3 {
				return d
			}
			depths = d
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("Depths = %v, want 3 na fila de uso", depths)
		return nil
	}
	if d := read(); d[queue.DeadLetterQueue] != 0 {
		t.Errorf("dead-letter = %d, want 0", d[queue.DeadLetterQueue])
	}

	if code, _, err := container.Exec(t.Context(), []string{"rabbitmqctl", "close_all_connections", "teste"}); err != nil || code != 0 {
		t.Fatalf("derrubando as conexões: código %d, erro %v", code, err)
	}
	time.Sleep(time.Second)
	// Uma tentativa só: com várias, uma leitura falha seguida de uma reconexão também
	// passaria, e essa leitura falha apagaria a série por um ciclo com o broker no ar.
	d, err := insp.Depths()
	if err != nil || d[queue.UsageQueue] != 3 {
		t.Fatalf("primeira leitura depois da queda = (%v, %v), want 3 na fila de uso", d, err)
	}
}

// Verifica que uma mensagem que derruba o worker não leva as vizinhas: com o prefetch de
// produção, só ela está sem ack na queda. O teste acima usa uma mensagem só, e passava
// com um prefetch de 20, que mandava todas para a dead-letter.
func TestMensagemQueDerrubaOWorkerNaoLevaAsVizinhas(t *testing.T) {
	ch := channel(t)
	for range 10 {
		publishEvent(t, ch, newEvent())
	}
	waitFor(t, "as 10 na fila", func() bool { return ready(t, ch, queue.UsageQueue) == 10 })

	for range queue.DeliveryLimit + 1 {
		conn, err := amqp.Dial(brokerURL)
		if err != nil {
			t.Fatal(err)
		}
		c, err := conn.Channel()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Qos(queue.DefaultConsumerOptions().Prefetch, 0, false); err != nil {
			t.Fatal(err)
		}
		deliveries, err := c.Consume(queue.UsageQueue, "", false, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		<-deliveries
		// Tempo para o broker entregar também o resto do prefetch, se houver.
		time.Sleep(300 * time.Millisecond)
		_ = conn.Close()
		waitFor(t, "as mensagens de volta", func() bool {
			return ready(t, ch, queue.UsageQueue)+ready(t, ch, queue.DeadLetterQueue) == 10
		})
	}
	waitFor(t, "a ruim na dead-letter", func() bool { return ready(t, ch, queue.DeadLetterQueue) >= 1 })
	if dl, left := ready(t, ch, queue.DeadLetterQueue), ready(t, ch, queue.UsageQueue); dl != 1 || left != 9 {
		t.Errorf("dead-letter = %d e fila = %d, want 1 e 9", dl, left)
	}
}
