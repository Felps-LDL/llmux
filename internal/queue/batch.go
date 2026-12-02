package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// BatchMessageVersion é a versão do formato de BatchMessage.
const BatchMessageVersion = 1

// BatchMessage aponta uma linha de um lote. O conteúdo e o estado da linha ficam no
// Postgres (ADR 0007).
type BatchMessage struct {
	Version int    `json:"v"`
	BatchID string `json:"batch_id"`
	Line    int    `json:"line"`
}

// BatchPublisher publica as linhas dos lotes com confirmação. Ao contrário do
// Publisher, é seguro para uso concorrente: quem o chama são os handlers HTTP.
type BatchPublisher struct {
	// Um canal de uma vaga, e não um Mutex: a espera pela vez precisa respeitar o
	// prazo de quem chama, e um broker que não responde segura a vez por segundos.
	turn   chan struct{}
	sender sender
}

// NewBatchPublisher cria um BatchPublisher. A conexão abre na primeira publicação.
func NewBatchPublisher(url string) *BatchPublisher {
	return &BatchPublisher{turn: make(chan struct{}, 1), sender: sender{url: url, exchange: BatchExchange}}
}

// PublishLines publica uma mensagem para cada uma das n linhas do lote. Um erro não diz
// quantas chegaram: o lote inteiro deve ser dado como não publicado.
func (p *BatchPublisher) PublishLines(ctx context.Context, batchID string, n int) error {
	select {
	case p.turn <- struct{}{}:
		defer func() { <-p.turn }()
	case <-ctx.Done():
		return fmt.Errorf("queue: esperando a vez de publicar: %w", ctx.Err())
	}

	now := time.Now()
	messages := make([]amqp.Publishing, n)
	for i := range messages {
		body, err := json.Marshal(BatchMessage{Version: BatchMessageVersion, BatchID: batchID, Line: i})
		if err != nil {
			return fmt.Errorf("queue: codificando linha de lote: %w", err)
		}
		messages[i] = amqp.Publishing{MessageId: batchID + "/" + strconv.Itoa(i), Timestamp: now, Body: body}
	}
	_, err := p.sender.send(ctx, messages)
	return err
}

// Close fecha a conexão com o broker.
func (p *BatchPublisher) Close() error {
	p.turn <- struct{}{}
	defer func() { <-p.turn }()
	return p.sender.Close()
}
