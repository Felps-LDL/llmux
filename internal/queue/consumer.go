package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Felps-LDL/llmux/internal/usage"
)

// defaultHandlerTimeout limita o processamento de uma mensagem. O handler recebe um contexto
// que o desligamento não cancela: um SIGTERM abortaria o INSERT no meio, a mensagem
// voltaria para a fila e seria processada de novo. Não haveria erro, pela idempotência,
// mas seria trabalho jogado fora. O prazo cabe nos 30 s padrão de um container.
const defaultHandlerTimeout = 10 * time.Second

// Handler processa um evento. Um erro embrulhado com Permanent manda a mensagem para a
// dead-letter; qualquer outro é tratado como temporário, e ela volta para a fila.
type Handler func(ctx context.Context, e usage.Event) error

// BatchHandler processa uma linha de lote, com os mesmos erros de Handler.
type BatchHandler func(ctx context.Context, m BatchMessage) error

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marca um erro como definitivo: tentar de novo nunca vai dar certo.
func Permanent(err error) error {
	return permanentError{err}
}

// IsPermanent diz se err foi marcado com Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// ConsumerOptions são os tamanhos e prazos do consumidor.
type ConsumerOptions struct {
	// Prefetch é quantas mensagens sem ack o broker entrega de uma vez. Sem limite, ele
	// empurraria a fila inteira para o primeiro worker: a memória cresceria sem fim, e
	// uma segunda réplica ficaria sem nada para fazer.
	Prefetch int
	// A espera antes de devolver uma mensagem com falha temporária dobra a cada falha
	// seguida, de MinRetry a MaxRetry. Sem ela, com o Postgres fora, o worker
	// devolveria e pegaria a mesma mensagem a toda velocidade, só enchendo o log.
	MinRetry time.Duration
	MaxRetry time.Duration
	// A espera entre tentativas de reconectar ao broker, de MinReconnect a
	// MaxReconnect.
	MinReconnect time.Duration
	MaxReconnect time.Duration
	// HandlerTimeout é o prazo de cada mensagem; zero usa o padrão.
	HandlerTimeout time.Duration
}

// DefaultConsumerOptions são os valores de produção.
func DefaultConsumerOptions() ConsumerOptions {
	return ConsumerOptions{
		// Quando o worker cai, toda mensagem sem ack ganha uma entrega, e não só a que o
		// derrubou: com 20, uma mensagem ruim levava 19 boas para a dead-letter. O
		// preço é vazão, 210 em vez de 665 mensagens/s com um handler de 1 ms (ADR 0006).
		Prefetch:     1,
		MinRetry:     time.Second,
		MaxRetry:     30 * time.Second,
		MinReconnect: time.Second,
		MaxReconnect: 30 * time.Second,
	}
}

// Consumer consome uma fila com ack manual, uma mensagem por vez.
type Consumer struct {
	url     string
	queue   string
	process func(ctx context.Context, body []byte) error
	opts    ConsumerOptions
	retry   time.Duration
}

// NewConsumer cria um Consumer da fila de uso.
func NewConsumer(url string, handler Handler, opts ConsumerOptions) *Consumer {
	return newConsumer(url, UsageQueue, opts, func(ctx context.Context, body []byte) error {
		var e usage.Event
		if err := decode(body, &e, &e.Version, usage.EventVersion); err != nil {
			return err
		}
		return handler(ctx, e)
	})
}

// NewBatchConsumer cria um Consumer da fila de lotes.
func NewBatchConsumer(url string, handler BatchHandler, opts ConsumerOptions) *Consumer {
	return newConsumer(url, BatchQueue, opts, func(ctx context.Context, body []byte) error {
		var m BatchMessage
		if err := decode(body, &m, &m.Version, BatchMessageVersion); err != nil {
			return err
		}
		return handler(ctx, m)
	})
}

func newConsumer(url, queue string, opts ConsumerOptions, process func(context.Context, []byte) error) *Consumer {
	if opts.HandlerTimeout == 0 {
		opts.HandlerTimeout = defaultHandlerTimeout
	}
	return &Consumer{url: url, queue: queue, process: process, opts: opts}
}

// decode lê body em out e confere a versão. Um campo renomeado numa versão nova viraria
// zero em silêncio, e zero tokens é um custo errado: melhor parar na dead-letter.
// out é any porque é o que json.Unmarshal aceita.
func decode(body []byte, out any, version *int, want int) error {
	if err := json.Unmarshal(body, out); err != nil {
		return Permanent(fmt.Errorf("corpo inválido: %w", err))
	}
	if *version != want {
		return Permanent(fmt.Errorf("versão %d desconhecida", *version))
	}
	return nil
}

// Run consome até o ctx ser cancelado, reconectando depois de cada queda do broker.
func (c *Consumer) Run(ctx context.Context) error {
	backoff := c.opts.MinReconnect
	for {
		connected, err := c.consume(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if connected {
			// A conexão funcionou antes de cair: a próxima tentativa começa do início.
			backoff = c.opts.MinReconnect
		}
		slog.Warn("consumidor sem broker, reconectando", "error", err, "espera", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, c.opts.MaxReconnect)
	}
}

// consume abre uma conexão e consome até ela cair ou o ctx ser cancelado. connected
// diz se a conexão chegou a funcionar.
func (c *Consumer) consume(ctx context.Context) (connected bool, err error) {
	conn, err := amqp.DialConfig(c.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return false, fmt.Errorf("queue: conectando: %w", err)
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return false, fmt.Errorf("queue: abrindo canal: %w", err)
	}
	if err := DeclareTopology(ch); err != nil {
		return false, err
	}
	if err := ch.Qos(c.opts.Prefetch, 0, false); err != nil {
		return false, fmt.Errorf("queue: limitando o prefetch: %w", err)
	}
	// autoAck false: a mensagem só sai da fila com o ack, depois de gravada.
	deliveries, err := ch.Consume(c.queue, "", false, false, false, false, nil)
	if err != nil {
		return false, fmt.Errorf("queue: consumindo: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return true, nil
		case d, ok := <-deliveries:
			if !ok {
				return true, errors.New("queue: o broker encerrou as entregas")
			}
			c.handle(ctx, d)
		}
	}
}

// handle aplica a regra das três mensagens: a inválida vai para a dead-letter, a com
// falha temporária volta para a fila depois de uma espera, e a que derruba o worker é
// pega pelo limite de entregas da fila (ver DeliveryLimit).
func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.HandlerTimeout)
	err := c.process(hctx, d.Body)
	cancel()
	switch {
	case err == nil:
		c.retry = 0
		if err := d.Ack(false); err != nil {
			slog.WarnContext(ctx, "confirmando mensagem", "error", err, "message_id", d.MessageId)
		}
	case IsPermanent(err):
		c.reject(ctx, d, err)
	default:
		c.retry = min(max(2*c.retry, c.opts.MinRetry), c.opts.MaxRetry)
		slog.WarnContext(ctx, "falha temporária, devolvendo à fila", "error", err, "message_id", d.MessageId, "espera", c.retry)
		// A mensagem fica segura (sem ack) durante a espera, e o
		// consumidor também espera: com o Postgres fora, as seguintes falhariam igual.
		select {
		case <-ctx.Done():
		case <-time.After(c.retry):
		}
		// requeue true não conta no limite de entregas: uma queda do banco não manda
		// eventos bons para a dead-letter.
		if err := d.Nack(false, true); err != nil {
			slog.WarnContext(ctx, "devolvendo mensagem", "error", err, "message_id", d.MessageId)
		}
	}
}

func (c *Consumer) reject(ctx context.Context, d amqp.Delivery, reason error) {
	slog.ErrorContext(ctx, "mensagem para a dead-letter", "error", reason, "message_id", d.MessageId)
	if err := d.Nack(false, false); err != nil {
		slog.WarnContext(ctx, "recusando mensagem", "error", err, "message_id", d.MessageId)
	}
}
