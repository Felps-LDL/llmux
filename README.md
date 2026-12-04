# llmux

[![ci](https://github.com/Felps-LDL/llmux/actions/workflows/ci.yml/badge.svg)](https://github.com/Felps-LDL/llmux/actions/workflows/ci.yml)

Gateway de LLMs em Go. API compatível com a da OpenAI na frente de múltiplos
provedores, com fallback, rate limiting, cache, contabilidade de custo e
observabilidade.

> **Estado:** Fase 4 de 5 concluída. O gateway atende `POST /v1/chat/completions`, com
> e sem streaming, na frente do Ollama, da OpenAI e da Anthropic, com fallback, circuit
> breaker, autenticação por chave de API, rate limit de pedidos e tokens, cache exato e
> cálculo de custo. Cada pedido gera um log JSON, métricas no Prometheus e um trace no
> Jaeger, com um painel pronto no Grafana. O uso e os lotes passam pelo RabbitMQ até um worker, com
> entrega pelo menos uma vez e consumidor idempotente. Kubernetes é o alvo da próxima
> fase.

## O alvo

O cliente usa o SDK da OpenAI que já tem e troca só a `base_url`. Em vez de um
modelo físico, pede um modelo lógico (`"fast"`, `"smart"`), e a configuração
decide quais provedores atendem, em que ordem.

```
  cliente  ────►  API (Go)  ──┬──►  rate limit  (Redis)
 (SDK OpenAI)                 ├──►  cache       (Redis)
                              └──►  router + circuit breaker
                                         │
                            ┌────────────┼────────────┐
                            ▼            ▼            ▼
                         OpenAI      Anthropic      Ollama

  API ──► fila de uso    ──► worker ──► Postgres (agregação de custo)
  API ──► fila de batch  ──► worker ──► processa lote
```

- **Fallback com circuit breaker:** 429, 5xx ou timeout cai para o próximo
  provedor; provedor fora do ar não recebe tráfego até se recuperar.
- **Rate limit por requisição e por token:** em LLM, tokens por minuto é o
  limite que importa.
- **Cache exato** por hash do prompt e dos parâmetros.
- **Caminho crítico síncrono**, com streaming. Assíncrono só para eventos de
  uso e processamento em lote.

## Fases

| Fase | Escopo | Estado |
|---|---|---|
| 0 | Repo, Makefile, golangci-lint, CI, Dockerfile | concluída |
| 1 | Interface `Provider`, provedor falso, router com fallback e breaker, custo, config, adaptador do Ollama, endpoint sem streaming | concluída |
| 2 | Streaming SSE, adaptadores da OpenAI e da Anthropic, autenticação por chave de API, rate limit e cache no Redis, Postgres, testcontainers | concluída |
| 3 | Logs estruturados, métricas Prometheus, tracing OTel, Grafana | concluída |
| 4 | Fila de uso e worker, custo por chave no Postgres, `/v1/files` e `/v1/batches`, profundidade das filas | concluída |
| 5 | Kubernetes com HPA pela fila | — |

## Rodando

O caminho mais curto precisa só do Docker:

```
make up    # gateway, worker, Ollama com llama3.2, Postgres, Redis e RabbitMQ
make down  # derruba; os dados do Postgres e o modelo ficam nos volumes
```

Na primeira vez, `make up` baixa a imagem do Ollama e o modelo (alguns GB) e só
termina depois que o modelo estiver pronto. As portas publicadas (gateway em 8080,
Postgres em 5432, Redis em 6379) ficam presas em `127.0.0.1`. A config usada é
[`deploy/config.compose.json`](deploy/config.compose.json).

Todo pedido precisa de uma chave de API. Crie uma com o próprio binário (a chave só
aparece nesta saída; o banco guarda só o hash):

```
docker compose -f deploy/docker-compose.yml exec gateway /gateway keys create -name eu
docker compose -f deploy/docker-compose.yml exec gateway /gateway keys create -name outro -rpm 10 -tpm 5000
docker compose -f deploy/docker-compose.yml exec gateway /gateway keys revoke -id 1
```

Cada chave tem um limite de pedidos e de tokens por minuto: os próprios (`-rpm`,
`-tpm`) ou o padrão de `rate_limit` na config. Os tokens são reservados antes da
chamada, pela estimativa da entrada mais o `max_tokens` (1024 se ausente), e acertados
com o uso real depois. Acima do limite, a resposta é `429` com `Retry-After`; toda
resposta traz os cabeçalhos `X-Ratelimit-*` no formato da OpenAI.

Pedidos com `"temperature": 0` passam por um cache exato, separado por chave de API e
válido pelo `cache.ttl` da config: um pedido idêntico volta do Redis, sem chamar o
provedor e com custo zero. O cabeçalho `X-Llmux-Cache` diz `hit`, `miss` ou `bypass`.

Os logs saem em JSON, uma linha por pedido, com status, duração, chave, modelo, provedor
e cache, mas nunca o conteúdo da conversa nem a chave de API. Toda resposta traz um
`X-Request-Id`, que liga as linhas de um mesmo pedido; o cliente pode mandar o próprio,
de até 64 letras, números, `.`, `_` ou `-`, para cruzar os logs dele com os do gateway.

As métricas do Prometheus ficam em `/metrics`, numa porta própria (2112), porque mostram
custos e ids de chave. No compose, ela fica presa em `127.0.0.1`:

```
curl localhost:2112/metrics | grep ^llm_
```

### Uso e custo por chave

Cada resposta atendida vira um evento de uso, publicado no RabbitMQ fora do caminho do
pedido, e o worker o grava no Postgres. Com o broker fora do ar, os eventos vão para uma
tabela de contingência e são publicados quando ele volta (ADR 0006). Quanto cada chave
gastou num período:

```
docker compose -f deploy/docker-compose.yml exec postgres psql -U llmux -d llmux -c "
  SELECT api_key_id, count(*) AS pedidos, sum(cost_picodollars) / 1e12 AS usd,
         count(*) FILTER (WHERE cached) AS do_cache
  FROM usage_events WHERE created_at >= date_trunc('month', now())
  GROUP BY api_key_id"
```

A fila e a dead-letter aparecem em <http://localhost:15672> (`llmux`/`llmux`).

### Lotes

Com o SDK da OpenAI, trocando só a `base_url`. Toda linha precisa de `max_tokens`, e cada
chave tem uma cota diária de linhas (ADR 0007):

```python
f = client.files.create(file=open("lote.jsonl", "rb"), purpose="batch")
b = client.batches.create(input_file_id=f.id, endpoint="/v1/chat/completions", completion_window="24h")
b = client.batches.retrieve(b.id)  # até b.status ser completed
print(client.files.content(b.output_file_id).text)
```

### Observabilidade

O `make up` também sobe o Prometheus, o Jaeger e o Grafana, já configurados:

| O quê | Onde | Para quê |
|---|---|---|
| Grafana | <http://localhost:3000> | O painel do llmux abre direto, sem login (para editar: `admin`/`admin`) |
| Jaeger | <http://localhost:16686> | O cronograma de cada pedido: escolha o serviço `llmux-gateway` |
| Prometheus | <http://localhost:9090> | As séries cruas, para consultas em PromQL |

O painel e as fontes de dados são arquivos versionados em
[`deploy/grafana/`](deploy/grafana/). Toda linha de log tem o `trace_id`, que abre o
mesmo pedido no Jaeger.

![Painel do llmux no Grafana: pedidos por status, latência p95, tempo até o primeiro token, tokens, custo por chave, acertos do cache e estado dos circuitos](docs/img/grafana.png)

O custo aparece zerado porque o Ollama tem preço zero na config. O pico de latência no
começo é o primeiro pedido: o Ollama carregando o modelo na memória.

![Trace de um pedido no Jaeger: 5 ms no gateway (autenticação, rate limit e cache) e 5,2 s no Ollama](docs/img/jaeger.png)

No cronograma de um pedido, a autenticação, o rate limit e o cache somam cerca de 5 ms,
e a chamada ao Ollama ocupa os 5,2 s restantes: o tempo do pedido é do provedor, e não
do gateway.

E use-a no cabeçalho `Authorization`:

```
curl http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer llmux_..." -d '{
  "model": "fast",
  "messages": [{"role": "user", "content": "Olá!"}]
}'
```

Com um SDK da OpenAI, troque só a `base_url` para `http://localhost:8080/v1` e a
`api_key` para a chave criada. A resposta traz o provedor e o custo em picodólares nos
cabeçalhos `X-Llmux-Provider` e `X-Llmux-Cost-Picodollars`.

Para desenvolver sem o gateway em container, com Go 1.27, golangci-lint 2.x e o
[Ollama](https://ollama.com/download) na máquina:

```
ollama pull llama3.2
cp config.example.json config.json
docker compose -f deploy/docker-compose.yml up -d postgres redis rabbitmq
go run ./cmd/gateway keys create -name eu   # com LLMUX_DATABASE_URL, como em make run
make run
```

Outros comandos:

```
make              # lint, test e build: o mesmo que o CI roda
make docker-build # gera a imagem llmux-gateway:dev
```

Para rodar a imagem fora do compose, monte a config e aponte o banco. No Linux, com o
Ollama na própria máquina:

```
docker run --rm --network host \
  -v "$PWD/config.json:/config.json:ro" -e LLMUX_CONFIG=/config.json \
  -e LLMUX_DATABASE_URL='postgres://llmux:llmux@localhost:5432/llmux?sslmode=disable' \
  llmux-gateway:dev
```

Variáveis de ambiente:

| Variável | Default | Uso |
|---|---|---|
| `LLMUX_ADDR` | `:8080` | endereço do servidor |
| `LLMUX_CONFIG` | `config.json` | caminho do arquivo de configuração |
| `LLMUX_DATABASE_URL` | — | obrigatória; o Postgres das chaves de API (`make run` usa o do compose) |
| `LLMUX_REDIS_URL` | — | obrigatória; o Redis do rate limit (`make run` usa o do compose) |
| `LLMUX_RABBITMQ_URL` | — | obrigatória; o broker dos eventos de uso. Fora do ar, os eventos vão para a contingência no Postgres (ADR 0006) |
| `LLMUX_LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |
| `LLMUX_METRICS_ADDR` | `:2112` (worker: `:2113`) | endereço de `/metrics`, `/healthz` e `/readyz`, separado da API |
| `LLMUX_WORKER_QUEUE` | as duas | só no worker: `usage` ou `batch` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | coletor OTLP/HTTP dos traces; sem ela, o tracing fica desligado |
| `OTEL_SERVICE_NAME` | `llmux-gateway` | nome do serviço nos traces |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | amostragem, pelas variáveis padrão do OpenTelemetry |
| `OPENAI_API_KEY` | — | chave da OpenAI; obrigatória só se `openai` estiver em `providers` |
| `ANTHROPIC_API_KEY` | — | chave da Anthropic; obrigatória só se `anthropic` estiver em `providers` |

O formato do arquivo está em [`config.example.json`](config.example.json). O gateway
não sobe se uma rota não tiver preço ou provedor configurado.

## Limitações atuais

- **Cache só sem streaming e com temperatura 0:** acima de zero, o cliente pede
  variedade. Dois pedidos iguais ao mesmo tempo chamam o provedor duas vezes, porque
  nenhum dos dois encontra a resposta do outro no cache.
- **Rate limit falha aberto:** com o Redis fora do ar, os pedidos passam sem limite (e
  o log avisa). Um stream interrompido mantém a reserva inteira, porque o uso real não
  chegou.
- **Custo por chave nas métricas:** `llm_cost_usd_total` tem o id da chave como rótulo, e
  cada chave multiplica as séries do Prometheus. Serve para centenas ou poucos milhares de
  chaves; acima disso, o custo por chave vem da tabela de uso no Postgres.
- **Chaves só pela linha de comando:** não há interface de administração (fora de
  escopo). Cada pedido consulta o banco, sem cache, para uma revogação valer na hora.
- **Stream interrompido não tem custo:** o uso só chega no fim do stream. No streaming,
  o custo vai como trailer HTTP, que muitos clientes ignoram.
- **OpenAI imitada pelo Ollama:** o adaptador da OpenAI funciona contra o `/v1` do Ollama,
  mas o Ollama ignora `max_completion_tokens`, então o limite de tokens não vale ali.
- **Anthropic sem `temperature`:** a versão `2026-10-21` da API recusa o campo com `400`,
  então a temperatura do cliente não é repassada. Sem `max_tokens`, o gateway manda 16000,
  porque a Anthropic exige o campo.
- **Só mensagens de texto:** `content` como lista de partes e o papel `tool` são
  recusados, então os recursos de ferramentas dos SDKs não funcionam.
- **Campos ignorados:** para os SDKs funcionarem, campos desconhecidos são aceitos e
  ignorados. Isso inclui `stop`, `top_p` e `seed`, que mudam a resposta.
- **Uma chamada de lote pode ser cobrada duas vezes** se o worker morrer entre a chamada e a
  gravação: nenhum provedor aceita uma chave de idempotência. É medido
  (`llm_batch_possible_double_charges_total`), e não evitado.
- **Lotes menores que os da OpenAI:** 1.000 linhas, 10 MB, 64 KB por linha, e `max_tokens`
  obrigatório. `metadata` é ignorado, e não há listagem de lotes nem de arquivos.
- **Uploads sem limite de simultâneos:** cada arquivo fica na memória enquanto chega.
- **Compatibilidade:** testada com `curl` e com os SDKs oficiais em Go e, para arquivos e a criação de lotes,
  em Python.

## Decisões

Cada decisão relevante tem um ADR em [`docs/decisions/`](docs/decisions/).

- [0001 — Imagem de runtime distroless](docs/decisions/0001-imagem-distroless.md)
- [0002 — Precificação pelo modelo da rota](docs/decisions/0002-precificacao-pelo-modelo-da-rota.md)
- [0003 — Fallback e circuit breaker](docs/decisions/0003-fallback-e-circuit-breaker.md)
- [0004 — Rate limit com reserva e acerto](docs/decisions/0004-rate-limit-com-reserva-e-acerto.md)
- [0005 — Observabilidade com os três sinais ligados pelo contexto](docs/decisions/0005-observabilidade-com-tres-sinais.md)
- [0006 — O evento de uso quando o broker está indisponível](docs/decisions/0006-evento-de-uso-com-broker-indisponivel.md)
- [0007 — Processamento em lote](docs/decisions/0007-processamento-em-lote.md)
- [0008 — Kubernetes e escala pela fila](docs/decisions/0008-kubernetes-e-escala-pela-fila.md)

## Custo

O Ollama local é o provedor padrão de desenvolvimento. Uma chave paga com limite
baixo serve só para provar que o gateway funciona com provedor real. Os testes
usam um provedor falso: o núcleo é testável sem rede, sem chave e sem custo.

Os adaptadores da OpenAI e da Anthropic foram testados contra o formato documentado
de cada API (com `httptest`) e contra o Ollama, que imita as duas. Ainda não foram
validados contra os provedores reais: uma imitação pode diferir em detalhes, como o
formato dos erros. Postgres, Redis e RabbitMQ rodam de verdade nos testes, com testcontainers.

## O que ficou de fora e por quê

- **Cache semântico.** Exige embeddings em toda requisição (custo) e pode
  devolver a resposta de uma pergunta parecida, mas diferente (correção). O
  cache exato não tem esse risco.
- **Multi-tenancy completo.** Isolamento real entre clientes (quotas, dados,
  chaves por tenant) é um produto por si só. Aqui a chave de API identifica o
  consumidor para rate limit e custo, e para por aí.
- **Interface de administração.** Configuração é arquivo versionado; métricas
  e dashboards vêm do Grafana.
- **Entrada de imagem e áudio.** Multiplica os formatos a normalizar entre
  provedores sem mudar nenhuma das decisões de arquitetura que o projeto quer
  demonstrar.
- **Fine-tuning.** É outro problema: treinamento, não roteamento.
