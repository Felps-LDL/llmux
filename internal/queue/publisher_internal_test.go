package queue

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Verifica o caso em que o broker cai no meio de um lote: o cliente fecha o canal de
// devoluções, e ler de um canal fechado nunca bloqueia. Sem o teste do ok, drainReturns
// girava para sempre. Este teste existe porque uma mutação travou a suíte, e a pilha
// das goroutines mostrou o laço; o prazo faz ele falhar, em vez de travar também.
func TestDrainReturnsParaComOCanalFechado(t *testing.T) {
	p := &Publisher{returns: make(chan amqp.Return, 1)}
	p.returns <- amqp.Return{MessageId: "a"}
	close(p.returns)

	done := make(chan map[string]bool, 1)
	go func() { done <- p.drainReturns() }()

	select {
	case got := <-done:
		if !got["a"] || len(got) != 1 {
			t.Errorf("devoluções = %v, want só a", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("drainReturns não terminou com o canal fechado")
	}
}
