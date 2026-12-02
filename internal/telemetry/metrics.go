package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Os baldes padrão do Prometheus vão de 5 ms a 10 s, e uma resposta de LLM passa
// disso com folga: todo pedido acima de 10 s cairia no mesmo balde, e o p95 ficaria
// cego justamente nos pedidos lentos.
var latencyBuckets = []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 40, 60, 120}

// O primeiro token chega bem antes da resposta inteira, então os baldes começam
// menores: a diferença entre 100 ms e 500 ms é o que o usuário sente.
var ttftBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}

// Metrics guarda as métricas do gateway. Um valor nil é válido e não mede nada, para
// os testes que não olham métricas não precisarem montar uma.
type Metrics struct {
	registry  *prometheus.Registry
	requests  *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	ttft      *prometheus.HistogramVec
	tokens    *prometheus.CounterVec
	cost      *prometheus.CounterVec
	cacheHits prometheus.Counter
	spilled   prometheus.Counter
	lost      prometheus.Counter
	depth     *prometheus.GaugeVec
	double    prometheus.Counter
}

// NewMetrics cria as métricas num registro próprio, e não no global do pacote: dois
// testes não somam no mesmo contador. circuits é lido a cada coleta (ver
// circuitCollector).
func NewMetrics(circuits func() map[string]int) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		// Rótulos de cardinalidade limitada: o status é um código, e o provedor e o
		// modelo vêm da config. Cada combinação é uma série guardada para sempre, então
		// um rótulo como o request_id criaria uma série por pedido.
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_requests_total",
			Help: "Pedidos atendidos, por provedor, modelo lógico e status HTTP.",
		}, []string{"provider", "model", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_request_duration_seconds",
			Help:    "Duração dos pedidos, do primeiro byte recebido à resposta completa.",
			Buckets: latencyBuckets,
		}, []string{"provider", "model"}),
		ttft: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "llm_time_to_first_token_seconds",
			Help:    "Tempo até o primeiro pedaço de um stream chegar ao cliente.",
			Buckets: ttftBuckets,
		}, []string{"provider"}),
		tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_tokens_total",
			Help: "Tokens cobrados pelos provedores, por direção (input ou output).",
		}, []string{"provider", "direction"}),
		// O api_key multiplica as séries pelo número de chaves. Fica só num contador,
		// nunca num histograma, e as chaves só crescem quando o operador cria uma:
		// diferente do nome do modelo, que vem do cliente. Para dezenas de milhares
		// de chaves, o custo por chave pertence ao Postgres (Fase 4).
		cost: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_cost_usd_total",
			Help: "Custo em dólares, por provedor, modelo físico e id da chave de API.",
		}, []string{"provider", "model", "api_key"}),
		cacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llm_cache_hits_total",
			Help: "Pedidos respondidos pelo cache, sem chamar o provedor.",
		}),
		spilled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llm_usage_events_spilled_total",
			Help: "Eventos de uso que não chegaram ao broker e foram para a contingência no Postgres.",
		}),
		// É o contador que um alerta deve olhar: o ADR 0006 aceita perder eventos só
		// numa morte abrupta ou com o broker e o Postgres fora juntos, e promete medir.
		lost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llm_usage_events_lost_total",
			Help: "Eventos de uso perdidos: nem o broker nem a contingência os receberam.",
		}),
		double: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llm_batch_possible_double_charges_total",
			Help: "Linhas de lote encontradas em execução sem fechar: a chamada pode ter sido cobrada sem registro.",
		}),
		// Cada réplica do gateway informa o mesmo número: uma consulta precisa de max,
		// e não de sum, senão três réplicas triplicariam a fila.
		depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "llm_queue_depth",
			Help: "Mensagens esperando em cada fila: a de uso, a dead-letter e a contingência no Postgres.",
		}, []string{"queue"}),
	}
	m.registry.MustRegister(
		m.requests,
		m.duration,
		m.ttft,
		m.tokens,
		m.cost,
		m.cacheHits,
		m.spilled,
		m.lost,
		m.depth,
		m.double,
		circuitCollector{states: circuits},
		// Memória, goroutines e GC do próprio processo: o básico para saber se o
		// problema é o gateway, e não o provedor.
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Handler serve as métricas no formato que o Prometheus lê.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveRequest registra um pedido terminado. Provedor e modelo vazios (um pedido
// recusado antes de chegar a um provedor) viram "none", para a série existir.
func (m *Metrics) ObserveRequest(provider, model string, status int, d time.Duration) {
	if m == nil {
		return
	}
	provider, model = orNone(provider), orNone(model)
	m.requests.WithLabelValues(provider, model, strconv.Itoa(status)).Inc()
	m.duration.WithLabelValues(provider, model).Observe(d.Seconds())
}

// ObserveUsage registra os tokens e o custo de uma resposta de provedor. model é o
// nome físico, o mesmo que define o preço (ADR 0002).
func (m *Metrics) ObserveUsage(provider, model string, apiKeyID int64, input, output int, picodollars int64) {
	if m == nil {
		return
	}
	m.tokens.WithLabelValues(provider, "input").Add(float64(input))
	m.tokens.WithLabelValues(provider, "output").Add(float64(output))
	m.cost.WithLabelValues(provider, model, strconv.FormatInt(apiKeyID, 10)).Add(float64(picodollars) / 1e12)
}

// ObserveTTFT registra o tempo até o primeiro pedaço de um stream.
func (m *Metrics) ObserveTTFT(provider string, d time.Duration) {
	if m == nil {
		return
	}
	m.ttft.WithLabelValues(provider).Observe(d.Seconds())
}

// CacheHit registra um pedido respondido pelo cache.
func (m *Metrics) CacheHit() {
	if m == nil {
		return
	}
	m.cacheHits.Inc()
}

// UsageSpilled registra eventos derramados na contingência.
func (m *Metrics) UsageSpilled(n int) {
	if m == nil {
		return
	}
	m.spilled.Add(float64(n))
}

// PossibleDoubleCharge registra uma linha de lote encontrada em execução.
func (m *Metrics) PossibleDoubleCharge() {
	if m == nil {
		return
	}
	m.double.Inc()
}

// SetQueueDepth registra o tamanho de uma fila.
func (m *Metrics) SetQueueDepth(queue string, n int) {
	if m == nil {
		return
	}
	m.depth.WithLabelValues(queue).Set(float64(n))
}

// ForgetQueueDepth apaga a série de uma fila que não pôde ser lida. Um gauge parado
// no último valor diria "fila vazia" com o broker fora; sem a série, o painel mostra
// "sem dados", que é a verdade.
func (m *Metrics) ForgetQueueDepth(queue string) {
	if m == nil {
		return
	}
	m.depth.DeleteLabelValues(queue)
}

// UsageLost registra eventos perdidos.
func (m *Metrics) UsageLost(n int) {
	if m == nil {
		return
	}
	m.lost.Add(float64(n))
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

var circuitDesc = prometheus.NewDesc(
	"llm_circuit_state",
	"Estado do circuito de cada provedor: 0 fechado, 1 aberto, 2 meio-aberto.",
	[]string{"provider"}, nil,
)

// circuitCollector lê o estado dos circuitos na hora da coleta, em vez de o breaker
// atualizar uma métrica a cada mudança: assim o router não conhece o Prometheus.
type circuitCollector struct {
	states func() map[string]int
}

func (c circuitCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- circuitDesc
}

func (c circuitCollector) Collect(ch chan<- prometheus.Metric) {
	if c.states == nil {
		return
	}
	for provider, state := range c.states() {
		ch <- prometheus.MustNewConstMetric(circuitDesc, prometheus.GaugeValue, float64(state), provider)
	}
}
