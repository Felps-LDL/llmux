package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Felps-LDL/llmux/internal/queue"
)

// Verifica que lotes publicados ao mesmo tempo chegam inteiros e sem mistura, num
// tamanho que passa de um lote de confirmação, e que nada vai para a fila de uso.
func TestPublishLinesDeVariosLotesAoMesmoTempo(t *testing.T) {
	ch := channel(t)
	p := queue.NewBatchPublisher(brokerURL)
	defer func() { _ = p.Close() }()

	const batches, lines = 3, 300
	var wg sync.WaitGroup
	for b := range batches {
		wg.Go(func() {
			if err := p.PublishLines(t.Context(), fmt.Sprintf("batch_%d", b), lines); err != nil {
				t.Errorf("PublishLines: %v", err)
			}
		})
	}
	wg.Wait()

	seen := map[queue.BatchMessage]bool{}
	for range batches * lines {
		d, ok := get(t, ch, queue.BatchQueue)
		if !ok {
			break
		}
		var m queue.BatchMessage
		if err := json.Unmarshal(d.Body, &m); err != nil {
			t.Fatal(err)
		}
		if m.Version != queue.BatchMessageVersion || m.Line < 0 || m.Line >= lines {
			t.Fatalf("mensagem = %+v", m)
		}
		seen[m] = true
	}
	if len(seen) != batches*lines {
		t.Errorf("mensagens distintas = %d, want %d", len(seen), batches*lines)
	}
	assertEmpty(t, ch, queue.UsageQueue, "as linhas de lote têm fila própria")
}

func TestPublishLinesSemBrokerFalha(t *testing.T) {
	p := queue.NewBatchPublisher("amqp://guest:guest@127.0.0.1:1/")
	if err := p.PublishLines(t.Context(), "batch_x", 1); err == nil {
		t.Error("PublishLines sem broker não falhou")
	}
}

// Verifica que a espera pela vez respeita o prazo: um endereço que aceita a conexão e
// nunca responde segura o primeiro, e o segundo não pode esperar por ele.
func TestPublishLinesNaoEsperaAVezAlemDoPrazo(t *testing.T) {
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan struct{})
	go func() {
		c, err := ln.Accept()
		if err == nil {
			close(accepted)
			defer func() { _ = c.Close() }()
		}
		<-t.Context().Done()
	}()
	p := queue.NewBatchPublisher("amqp://guest:guest@" + ln.Addr().String() + "/")
	first := make(chan struct{})
	go func() { defer close(first); _ = p.PublishLines(context.Background(), "a", 1) }()
	<-accepted

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.PublishLines(ctx, "b", 1); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Errorf("erro = %v em %v, want o prazo em ~100 ms", err, time.Since(start))
	}
	_ = ln.Close()
	<-first
}
