package usage

import (
	"crypto/rand"
	"time"
)

// EventVersion é a versão do formato de Event. O worker recusa uma versão que não
// conhece e a manda para a dead-letter, em vez de gravar um evento que ele não sabe
// ler: um campo renomeado viraria zero em silêncio, e zero tokens é um custo errado.
const EventVersion = 1

// Event é o registro de uma resposta atendida, publicado pelo gateway e gravado pelo
// worker. É o contrato entre os dois processos, por isso os nomes no JSON são
// explícitos e não mudam sem mudar EventVersion.
type Event struct {
	Version int    `json:"v"`
	ID      string `json:"id"`
	// CreatedAt é a hora em que o gateway criou o evento, e não a da gravação: uma
	// reentrega tardia carrega a mesma hora (ver o particionamento no backlog).
	CreatedAt    time.Time `json:"created_at"`
	RequestID    string    `json:"request_id"`
	APIKeyID     int64     `json:"api_key_id"`
	LogicalModel string    `json:"logical_model"`
	Provider     string    `json:"provider"`
	// Model é o nome físico, o que define o preço (ADR 0002).
	Model            string `json:"model"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	CostPicodollars  int64  `json:"cost_picodollars"`
	// Cached marca um acerto do cache: custo zero, mas um pedido atendido, para dar
	// para contar pedidos por chave e quanto o cache economizou.
	Cached bool `json:"cached"`
}

// NewEventID gera o id de um evento. É ele que torna o worker idempotente: o mesmo
// evento entregue duas vezes tem o mesmo id, e a segunda gravação não faz nada.
// 130 bits aleatórios tornam uma colisão entre eventos diferentes desprezível.
func NewEventID() string {
	return rand.Text()
}
