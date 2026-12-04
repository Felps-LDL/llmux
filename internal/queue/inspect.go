package queue

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Inspector lê o tamanho das filas. Mantém uma conexão própria, separada da do
// publicador: o publicador é de uma goroutine só, e misturar os dois exigiria uma
// trava no caminho dos eventos.
type Inspector struct {
	url  string
	conn *amqp.Connection
	ch   *amqp.Channel
}

// NewInspector cria um Inspector. A conexão abre na primeira leitura.
func NewInspector(url string) *Inspector {
	return &Inspector{url: url}
}

// InspectedQueues são as filas que o Inspector lê.
var InspectedQueues = []string{UsageQueue, DeadLetterQueue, BatchQueue, BatchDeadLetterQueue}

// Depths devolve as mensagens prontas em cada fila de InspectedQueues. As que estão
// com um consumidor, sem ack, não entram: já estão sendo processadas, e o que importa
// para escalar o worker é o trabalho que ainda nem começou.
func (i *Inspector) Depths() (map[string]int, error) {
	if i.ch == nil || i.ch.IsClosed() {
		i.reset()
		conn, err := amqp.DialConfig(i.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
		if err != nil {
			return nil, fmt.Errorf("queue: conectando: %w", err)
		}
		ch, err := conn.Channel()
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("queue: abrindo canal: %w", err)
		}
		i.conn, i.ch = conn, ch
	}

	depths := make(map[string]int, len(InspectedQueues))
	for _, q := range InspectedQueues {
		// Passivo: só pergunta, sem criar. Uma fila que não existe fecha o canal, e a
		// próxima leitura abre outro.
		info, err := i.ch.QueueDeclarePassive(q, true, false, false, false, nil)
		if err != nil {
			i.reset()
			return nil, fmt.Errorf("queue: lendo %s: %w", q, err)
		}
		depths[q] = info.Messages
	}
	return depths, nil
}

func (i *Inspector) reset() {
	if i.conn != nil {
		_ = i.conn.Close()
	}
	i.conn, i.ch = nil, nil
}

// Close fecha a conexão.
func (i *Inspector) Close() error {
	i.reset()
	return nil
}
