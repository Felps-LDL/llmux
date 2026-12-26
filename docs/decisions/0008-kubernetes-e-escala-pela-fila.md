# ADR 0008 — Kubernetes e escala pela fila

- Status: aceito
- Data: 2026-12-04
- Fase: 5

## Contexto

O gateway e o worker rodam no compose, com uma réplica de cada. A Fase 5 os leva ao
Kubernetes, com o worker escalando pela fila, num cluster local com kind.

O que o Kubernetes muda não é onde os processos rodam, e sim que eles passam a morrer e
nascer por rotina: deploy, escala, troca de nó. Tudo o que os ADRs 0006 e 0007 decidiram
sobre desligamento passa a acontecer todo dia.

## Decisões

### 1. O KEDA escala o worker, lendo `llm_queue_depth` no Prometheus

| | prometheus-adapter | **KEDA** | HPA por CPU |
|---|---|---|---|
| Lê a profundidade da fila | Sim | Sim | Não |
| Onde fica a regra | Num arquivo de conversão à parte | Num `ScaledObject`, ao lado do deployment | — |
| Série ausente ou Prometheus fora | Erro, e o HPA não age | Configurável (`fallback`) | — |
| Última release (em 2026-12-04) | v0.12.0, maio de 2024 | v2.21.1, novembro de 2026 | — |
| Custo | Uma peça | Operador, servidor de métricas e webhooks | metrics-server |

A CPU não serve: o worker espera rede e banco, e fica ocioso com a fila cheia. O gatilho
de RabbitMQ do próprio KEDA dispensaria o Prometheus, mas leria outra coisa que não a
métrica dos painéis.

A consulta é `max(llm_queue_depth{queue="llmux.usage"})`: cada réplica do gateway informa
o mesmo número, e um `sum` com 2 réplicas dobraria a fila.

**A série ausente não é zero.** O gateway apaga a série quando não consegue ler o broker
(Fase 4), para não dizer "fila vazia". O padrão do KEDA desfaz isso: com
`ignoreNullValues: true`, um resultado vazio vira **0** (conferido no código da v2.21.1,
`prometheus_scaler.go`), e os workers seriam reduzidos com a fila crescendo. Por isso:

- **`ignoreNullValues: "false"`**: o resultado vazio é um erro;
- **`fallback` com `behavior: currentReplicas`**: depois de 3 erros seguidos, as réplicas
  ficam como estão. Sem métrica, nem subir nem descer tem justificativa.

| Parâmetro | Valor | Motivo |
|---|---|---|
| Mínimo | 1 | Com 0, o primeiro evento esperaria um pod nascer |
| Máximo | 5 | Cada pod abre um pool no Postgres, que aceita 100 conexões por padrão |
| Alvo por réplica | 1.000 mensagens | Perto de 5 s de trabalho: 210 mensagens/s medidas com prefetch 1 e um handler de 1 ms |

O alvo é uma estimativa a partir dessa medição, e não uma medição no cluster.

### 2. Dois deployments de worker, da mesma imagem

O binário consome as duas filas. Escalá-lo pela fila de uso multiplicaria também as
chamadas de lote: 5 réplicas seriam 20 simultâneas, e o freio do ADR 0007 (4 por worker)
deixaria de existir.

| | `worker-usage` | `worker-batch` |
|---|---|---|
| Consome | `llmux.usage` | `llmux.batch`, e expira lotes |
| Réplicas | 1 a 5, pelo KEDA | 1, fixa |
| Precisa de chaves de provedor | Não | Sim |
| Desligamento | Até 10 s por mensagem; 30 s de graça | Até 340 s; 350 s de graça |
| Estratégia de rollout | `RollingUpdate` | `Recreate` |

Uma variável escolhe a fila; sem ela, o worker consome as duas, como no compose. Aumentar
o `worker-batch` é decisão de quem conhece o limite do provedor, e não do autoscaler.

**`Recreate` no lote**, e não o padrão: com `RollingUpdate`, o pod novo nasce com o velho
ainda terminando as linhas dele, e por até 350 s seriam 8 chamadas simultâneas. O preço é
um lote parado durante o rollout.

Com as chaves dos provedores só no `worker-batch` e no gateway, o `worker-usage` deixa de
precisar delas.

### 3. Probes: vivo e pronto são perguntas diferentes

Nenhum dos dois binários tem hoje um endpoint de saúde.

- **Liveness (`/healthz`)** só diz que o processo responde. Não consulta nada: com o
  Postgres fora, reiniciar o gateway não o conserta, e derrubaria junto os eventos do
  buffer (ADR 0006).
- **Readiness (`/readyz`)** diz se deve receber tráfego: falha antes de a subida terminar
  e a partir do `SIGTERM`. **Também não consulta as dependências.** Todas as réplicas
  dividem o mesmo Postgres: se a readiness dependesse dele, uma queda tiraria todas de uma
  vez, e o cliente receberia conexão recusada em vez de um erro do gateway.

O worker não recebe tráfego e só precisa da liveness.

Os endpoints ficam na porta das métricas, que muda em dois pontos: **abre antes do banco**,
ou uma migration de minutos pareceria um processo morto, e **fecha por último**. Antes, ela
fechava na hora do `SIGTERM`: a readiness não teria quem respondesse, e os eventos perdidos
no desligamento nunca seriam coletados.

### 4. O desligamento do gateway espera o tráfego parar

O `SIGTERM` e a retirada do pod dos endpoints acontecem em paralelo. Por alguns segundos,
chegam pedidos a um pod que já começou a fechar. Um `preStop` de **5 s** segura o `SIGTERM`
enquanto a retirada se propaga. Usa a ação `sleep` do Kubernetes, porque a imagem
distroless não tem shell.

```
preStop (sleep)                 5 s
 + pedidos em andamento        30 s   (ADR 0006)
 + buffer no broker            10 s
 + contingência                 5 s
 = pior caso                   50 s   →  terminationGracePeriodSeconds: 60
```

O `preStop` conta dentro do período de graça. O ADR 0006 previa 45 s; sobram 10.

O gateway fica com **2 réplicas fixas** e `maxUnavailable: 0`: um pod só sai depois de o
substituto estar pronto. Escalar o gateway está fora desta fase.

### 5. Métricas por pod, sem permissão na API do Kubernetes

O Prometheus precisa coletar cada réplica, e não uma ao acaso atrás do `Service`. Um
`Service` headless com `dns_sd_configs` devolve o endereço de todas. A descoberta nativa
(`kubernetes_sd_configs`) exigiria um `ServiceAccount` com permissão de listar pods.

### 6. No kind, um provedor falso

O Ollama precisa de vários GB e deixaria lento o que se quer medir, que é a escala e o
desligamento. Um pequeno servidor fala o protocolo do Ollama, com a latência configurável.
Ele tem a própria imagem: código de teste não entra na imagem de produção. O Ollama
continua no compose.

### Manifestos com kustomize

Uma base e um overlay para o kind. O kustomize já vem no `kubectl`. O Helm foi descartado:
resolve a distribuição de um chart para ambientes de terceiros, um problema que este
projeto não tem.

Segredos não são versionados. O overlay do kind gera os dele com valores de
desenvolvimento, os mesmos do compose.

### Conexões e imagem

**Cada deployment limita o seu pool no Postgres.** O padrão do pgx é uma conexão por CPU
do nó, e 8 pods num nó de 12 CPUs somariam 96 das 100 aceitas, sem contar um rollout:

| | Pods, no pior rollout | Conexões por pod | Total |
|---|---|---|---|
| Gateway | 3 | 10 | 30 |
| `worker-usage` | 7 | 2 | 14 |
| `worker-batch` | 1 | 6 | 6 |
| **Total** | | | **50** |

**A tag da imagem local é o id dela.** Com uma tag fixa, uma imagem nova não muda o
manifesto, e os pods seguem com o código antigo. O build local vai sem o atestado de
proveniência, que leva a data e mudaria o id a cada build.

## Fora desta decisão

- **Alta disponibilidade de Postgres, Redis e RabbitMQ.** Entram como uma instância cada,
  com volume. Em produção, seriam serviços gerenciados ou operadores. A fila é `quorum`,
  mas com um nó só ela não é replicada.
- **Ingress, TLS e NetworkPolicy.** O acesso é por `port-forward`.
- **Escala do gateway e do `worker-batch`.**

## Critério de aceitação

Num cluster kind, com tudo o que os manifestos criam:

1. com a fila cheia, o `worker-usage` sobe, e o número de réplicas confere com a conta;
2. com a fila vazia, ele desce a 1, e nenhum evento se perde nem vai para a dead-letter;
3. com o RabbitMQ fora, a série some, e as réplicas **não** descem;
4. com o Prometheus fora, as réplicas também não descem;
5. um rollout do gateway sob carga não devolve nenhum erro ao cliente;
6. um rollout do `worker-batch` no meio de um lote não deixa linha sem fechar;
7. com o `worker-usage` em 5 réplicas, o provedor não recebe mais de 4 chamadas de lote
   simultâneas.

### Medido no kind (critérios 1 a 4 e 7)

| Critério | Resultado |
|---|---|
| 1. Fila cheia | 5.000 eventos com o KEDA pausado em 0; ao soltar, **4** réplicas em 10 s. O HPA leu a fila já em 3.643, e 3.643 / 1.000 arredonda para 4 |
| 2. Fila vazia | Desceu a 1 dois minutos depois, pela estabilização. 29.000 pedidos, **29.000 gravados**, dead-letter vazia |
| 3. RabbitMQ fora por 4 min, com 5 réplicas | **Ficaram 5.** `Fallback` ativo em 1 min (3 falhas) |
| 3, controle com `ignoreNullValues: true` | **Caíram para 1** com o RabbitMQ fora, e o `Fallback` nunca entrou |
| 4. Prometheus fora por 4 min, com 5 réplicas | Ficaram 5 |
| 7. Lote de 40 linhas com 5 réplicas de uso | Máximo de **4** chamadas simultâneas ao provedor |

O controle é o que prova a decisão: sem ele, "as réplicas ficaram" poderia ser só a
estabilização demorando.

Na primeira subida, o `keda-operator` reinicia uma vez, com código 0: ele gera os
certificados do webhook e sai de propósito para carregá-los
(`RestartOnSecretRefresh`).

## Consequências

- **A escala depende do Prometheus.** Com ele fora, as réplicas congelam. É a falha
  escolhida, e não a pior.
- **A escala reage com atraso:** 5 s da leitura do gateway, mais a coleta do Prometheus,
  mais o ciclo do HPA. A fila absorve a espera, que é o papel dela.
- **O KEDA é mais uma peça para operar**, com permissões amplas no cluster.
- **Um rollout do `worker-batch` pode levar quase 6 minutos**, esperando uma linha terminar.
- **Um pod que morre sem `SIGTERM`** (queda do nó, falta de memória) ainda perde o buffer do
  gateway e deixa linhas de lote sem fechar, como nos ADRs 0006 e 0007. O Kubernetes não
  muda isso; só torna mais frequente.
