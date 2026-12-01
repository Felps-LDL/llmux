package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Felps-LDL/llmux/internal/usage"
)

// ErrUnroutable indica mensagens que o broker devolveu por não terem fila de destino.
// Elas não contam como confirmadas, mesmo que o broker as confirme depois.
var ErrUnroutable = errors.New("queue: mensagem sem fila de destino")

const (
	// maxBatch é o maior lote publicado de uma vez, e também a capacidade do canal de
	// devoluções. O cliente espera só 5 s para entregar uma devolução nesse canal e,
	// se ele estiver cheio, a descarta em silêncio: a mensagem sem destino pareceria
	// confirmada. Com uma vaga por mensagem do lote, nenhuma é descartada.
	maxBatch = 256

	dialTimeout = 5 * time.Second

	// confirmTimeout limita a espera pelas confirmações de um lote, qualquer que seja
	// o prazo de quem chama. O publicador roda num laço sem fim: um broker que para de
	// responder sem fechar a conexão o deixaria parado para sempre, com o buffer
	// enchendo em silêncio. São os mesmos 10 s do dreno no desligamento (ADR 0006).
	confirmTimeout = 10 * time.Second
)

// Publisher publica eventos de uso com confirmação. Não é seguro para uso
// concorrente: um canal com confirmações pertence a uma goroutine só, que no gateway
// é o laço do publicador.
type Publisher struct {
	url     string
	conn    *amqp.Connection
	ch      *amqp.Channel
	returns chan amqp.Return
}

// NewPublisher cria um Publisher. A conexão é aberta no primeiro Publish, e reaberta
// depois de uma queda: o broker fora do ar na subida do gateway não é erro (ADR 0006).
func NewPublisher(url string) *Publisher {
	return &Publisher{url: url}
}

// Publish publica os eventos e devolve os ids confirmados pelo broker. Um evento só é
// confirmado depois que o broker o gravou; os não confirmados devem ser publicados de
// novo, ou derramados na contingência. Pode devolver uma parte confirmada junto com
// um erro.
func (p *Publisher) Publish(ctx context.Context, events []usage.Event) ([]string, error) {
	var confirmed []string
	for start := 0; start < len(events); start += maxBatch {
		ids, err := p.publishBatch(ctx, events[start:min(start+maxBatch, len(events))])
		confirmed = append(confirmed, ids...)
		if err != nil {
			return confirmed, err
		}
	}
	return confirmed, nil
}

func (p *Publisher) publishBatch(ctx context.Context, events []usage.Event) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()

	if err := p.connect(); err != nil {
		return nil, err
	}
	// Devoluções de um lote anterior que já terminou não dizem nada sobre este.
	p.drainReturns()

	type pending struct {
		id      string
		confirm *amqp.DeferredConfirmation
	}
	sent := make([]pending, 0, len(events))
	for _, e := range events {
		body, err := json.Marshal(e)
		if err != nil {
			return nil, fmt.Errorf("queue: codificando evento: %w", err)
		}
		// mandatory faz o broker devolver uma mensagem que não tem fila para ir. Sem
		// ele, ela seria confirmada e jogada fora: se alguém apagasse a fila, todo
		// evento pareceria entregue.
		dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, UsageExchange, "", true, false, amqp.Publishing{
			// Persistente: a mensagem sobrevive a um restart do broker.
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			MessageId:    e.ID,
			Timestamp:    e.CreatedAt,
			Body:         body,
		})
		if err != nil {
			p.reset()
			return nil, fmt.Errorf("queue: publicando: %w", err)
		}
		sent = append(sent, pending{id: e.ID, confirm: dc})
	}

	var acked []string
	for _, s := range sent {
		ok, err := s.confirm.WaitContext(ctx)
		if err != nil {
			// Sem saber o que o broker fez, o lote inteiro conta como não confirmado:
			// publicado de novo, ele é absorvido pelo worker.
			p.reset()
			return nil, fmt.Errorf("queue: esperando confirmação: %w", err)
		}
		if ok {
			acked = append(acked, s.id)
		}
	}

	// O cliente entrega cada devolução antes de processar a confirmação da mesma
	// mensagem, então, com as confirmações recebidas, as devoluções já estão no canal.
	returned := p.drainReturns()
	confirmed := make([]string, 0, len(acked))
	for _, id := range acked {
		if !returned[id] {
			confirmed = append(confirmed, id)
		}
	}
	switch {
	case len(returned) > 0:
		return confirmed, ErrUnroutable
	case len(confirmed) < len(events):
		return confirmed, errors.New("queue: o broker recusou mensagens (nack)")
	}
	return confirmed, nil
}

// drainReturns esvazia o canal de devoluções sem esperar, e devolve os ids.
func (p *Publisher) drainReturns() map[string]bool {
	returned := map[string]bool{}
	for {
		select {
		// O cliente fecha este canal quando o canal AMQP cai, e ler de um canal fechado
		// devolve o valor zero na hora, para sempre: sem o ok, uma queda do broker no
		// meio de um lote deixaria o publicador girando a 100% de CPU.
		case r, ok := <-p.returns:
			if !ok {
				return returned
			}
			returned[r.MessageId] = true
		default:
			return returned
		}
	}
}

// connect abre a conexão e o canal se eles não existirem ou tiverem caído.
func (p *Publisher) connect() error {
	if p.ch != nil && !p.ch.IsClosed() {
		return nil
	}
	p.reset()

	conn, err := amqp.DialConfig(p.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return fmt.Errorf("queue: conectando: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("queue: abrindo canal: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = conn.Close()
		return fmt.Errorf("queue: ligando as confirmações: %w", err)
	}
	if err := DeclareTopology(ch); err != nil {
		_ = conn.Close()
		return err
	}
	p.conn, p.ch = conn, ch
	p.returns = ch.NotifyReturn(make(chan amqp.Return, maxBatch))
	return nil
}

// reset descarta a conexão. Um canal com erro não pode ser reaproveitado no AMQP, e a
// próxima publicação abre outro.
func (p *Publisher) reset() {
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.conn, p.ch = nil, nil
}

// Close fecha a conexão com o broker.
func (p *Publisher) Close() error {
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close()
	p.conn, p.ch = nil, nil
	return err
}
