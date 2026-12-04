// Package queue liga o gateway e o worker ao RabbitMQ: a topologia das filas, a
// publicação com confirmação e o consumo com ack manual.
package queue

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	UsageExchange      = "llmux.usage"
	UsageQueue         = "llmux.usage"
	DeadLetterExchange = "llmux.usage.dlx"
	DeadLetterQueue    = "llmux.usage.dlq"

	BatchExchange           = "llmux.batch"
	BatchQueue              = "llmux.batch"
	BatchDeadLetterExchange = "llmux.batch.dlx"
	BatchDeadLetterQueue    = "llmux.batch.dlq"

	// DeliveryLimit é quantas vezes uma mensagem pode voltar à fila por uma queda do
	// consumidor (o canal fechou sem ack) antes de ir para a dead-letter. É a defesa
	// contra a mensagem que derruba o worker toda vez que ele a lê.
	//
	// Medido no RabbitMQ 4: um nack com requeue não conta para o limite, e volta para
	// sempre. Uma mensagem inválida tem de ser recusada sem requeue, e vai direto para a
	// dead-letter; uma falha temporária usa o requeue justamente por não contar, para
	// uma queda do Postgres não mandar eventos bons para a dead-letter.
	DeliveryLimit = 5
)

// DeclareTopology declara as exchanges e as filas. É idempotente, e o gateway e o
// worker a chamam na subida: a topologia fica versionada com o código que a usa, e
// não num arquivo do broker.
//
// Mudar os argumentos de uma fila já existente não funciona por aqui: o broker recusa
// a redeclaração com outros argumentos (PRECONDITION_FAILED). Uma mudança dessas exige
// uma policy do RabbitMQ ou uma fila nova.
func DeclareTopology(ch *amqp.Channel) error {
	if err := declareWorkQueue(ch, UsageExchange, UsageQueue, DeadLetterExchange, DeadLetterQueue); err != nil {
		return err
	}
	return declareWorkQueue(ch, BatchExchange, BatchQueue, BatchDeadLetterExchange, BatchDeadLetterQueue)
}

// declareWorkQueue declara uma fila de trabalho e a dead-letter dela.
func declareWorkQueue(ch *amqp.Channel, exchange, queue, dlx, dlq string) error {
	if err := ch.ExchangeDeclare(dlx, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		return fmt.Errorf("queue: declarando a exchange %s: %w", dlx, err)
	}
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, amqp.Table{
		"x-queue-type": "quorum",
	}); err != nil {
		return fmt.Errorf("queue: declarando a fila %s: %w", dlq, err)
	}
	if err := ch.QueueBind(dlq, "", dlx, false, nil); err != nil {
		return fmt.Errorf("queue: ligando a fila %s: %w", dlq, err)
	}

	// Fanout: a mensagem não precisa de roteamento, e um consumidor novo (um alerta de
	// custo, uma exportação) ganha a própria fila sem mudar o gateway.
	if err := ch.ExchangeDeclare(exchange, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		return fmt.Errorf("queue: declarando a exchange %s: %w", exchange, err)
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
		// Quorum é o tipo durável e replicado atual, e tem o limite de entregas
		// nativo; numa fila clássica, as reentregas teriam de ser contadas à mão.
		"x-queue-type":           "quorum",
		"x-delivery-limit":       DeliveryLimit,
		"x-dead-letter-exchange": dlx,
		// Sem at-least-once, o broker manda a mensagem à dead-letter uma vez, sem
		// confirmação, e ela pode se perder no caminho. Com ela, a mensagem só sai
		// daqui depois que a dead-letter a confirma. A estratégia exige reject-publish.
		"x-dead-letter-strategy": "at-least-once",
		"x-overflow":             "reject-publish",
	}); err != nil {
		return fmt.Errorf("queue: declarando a fila %s: %w", queue, err)
	}
	if err := ch.QueueBind(queue, "", exchange, false, nil); err != nil {
		return fmt.Errorf("queue: ligando a fila %s: %w", queue, err)
	}
	return nil
}
