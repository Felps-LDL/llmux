# Backlog

Ideias que surgiram fora da fase em que faziam sentido. Cada item diz por que
existe; nenhum entra sem passar pela fase em andamento.

## Segurança da cadeia de suprimentos

- **Fixar as actions do CI por SHA de commit, não por tag.** Uma tag como `@v7`
  pode ser movida pelo dono da action para outro commit; um SHA não. Se a
  action for comprometida, a tag passa a apontar para o código malicioso.
  Origem: Fase 0, `ci.yml`.
- **Fixar a imagem base por digest.** Mesmo motivo: `static-debian12:nonroot`
  é uma tag móvel, então dois builds do mesmo commit podem gerar imagens
  diferentes. Origem: Fase 0, ADR 0001.

## API

- **Tratar os campos da OpenAI que hoje são ignorados.** `stop`, `top_p` e `seed`, entre
  outros, mudam a resposta, e o cliente não recebe nenhum aviso. Foi assim que o
  `max_completion_tokens` passou despercebido até o teste com um SDK real. Cada campo
  precisa de uma decisão: repassar ou recusar. Origem: Fase 1, teste com o SDK.
- **Cobrar streams interrompidos.** O uso só chega no último pedaço; se o stream cai
  antes, o gateway não sabe quanto o provedor cobrou e não registra custo. Opções: estimar
  pelos pedaços entregues ou contar os tokens no gateway. Importa na Fase 4, quando o custo
  vira registro por chave de API. Origem: Fase 2, streaming.

## Cache

- **Cache no streaming.** Hoje só pedidos sem streaming usam o cache. Um acerto
  precisaria ser devolvido como uma sequência de eventos SSE, e um stream só pode ser
  gravado depois de terminar. Origem: Fase 2, cache exato.
- **Pedidos iguais simultâneos.** Dois pedidos idênticos ao mesmo tempo dão dois miss
  e chamam o provedor duas vezes. Um singleflight resolveria dentro de uma réplica;
  entre réplicas, seria preciso uma trava no Redis. Origem: Fase 2, cache exato.

## Uso e mensageria

- **Particionamento ou retenção da tabela de uso.** Ela cresce uma linha por pedido, e é
  também o que garante a idempotência do worker, pelo `ON CONFLICT` no id do evento: não
  dá para apagar linhas sem pensar em como uma reentrega tardia seria detectada.
  Particionar por mês resolve o tamanho, com um cuidado: no Postgres, o `UNIQUE` de uma
  tabela particionada precisa incluir a chave de partição. A chave tem que ser a hora em
  que o gateway criou o evento, que viaja nele, e não a hora da gravação: uma reentrega
  tardia gravada no mês seguinte cairia em outra partição e passaria pelo `ON CONFLICT`.
  Origem: Fase 4, ADR 0006.
- **Fase 5: `terminationGracePeriodSeconds: 60` no deployment do gateway.** O pior caso do
  desligamento é de 45 s (30 de pedidos em andamento, 10 de dreno no broker e 5 de
  contingência). Com o padrão de 30 s, o `SIGKILL` cortaria o dreno. Origem: Fase 4,
  ADR 0006.
- **Fase 5: o HPA do worker lê `max by (queue) (llm_queue_depth{queue="llmux.usage"})`.**
  `max`, e não `sum`: cada réplica do gateway informa o mesmo número. Precisa de um
  adaptador de métricas externas (prometheus-adapter ou KEDA), uma decisão da Fase 5.
- **Republicar o que está na dead-letter.** Hoje só à mão, pela interface do RabbitMQ.
  Origem: ADR 0006.
- **Alertas sobre as filas.** Dead-letter acima de zero (alguém precisa olhar) e
  contingência acima de zero por mais de alguns minutos com o broker no ar (a drenagem
  parou). Hoje as séries existem, mas não há Alertmanager no compose. Origem: Fase 4.
- **Gravação em lote no worker.** Hoje é um `INSERT` por mensagem; e o worker usa
  prefetch 1. Juntar um lote exige um prefetch maior, e com ele as vizinhas de uma mensagem
  ruim vão junto para a dead-letter (ADR 0006). Só vale medir
  quando a fila não esvaziar com algumas réplicas. Origem: Fase 4.

## Lotes

- **Cota diária de lote por tokens, além da de linhas.** A cota em linhas com
  `max_tokens` obrigatório limita o pior caso da saída, e não o consumo real. Lacuna
  nomeada no ADR 0007, decisão 4.
- **Republicar lotes gravados e nunca publicados.** Um gateway que morre entre as duas
  etapas deixa o lote parado até expirar. Origem: ADR 0007.
- **Fase 5: `terminationGracePeriodSeconds: 350` no deployment do worker.** A tentativa
  (5 min com uma rota), mais 10 s, mais 30 s para gravar. Com o padrão de 30 s, o
  `SIGKILL` deixaria linhas sem fechar, que seriam pagas de novo. Origem: ADR 0007.
- **Espera por linha entre as tentativas de um lote.** Hoje a espera é de cada
  consumidor, e a mensagem devolvida vai para outro: 5 tentativas cabem em poucos
  segundos. Origem: ADR 0007.
- **Guardar o `metadata` do lote.** Hoje é aceito e ignorado.
- **Limite global por provedor, com prioridade para o tráfego online.** O lote não usa
  o balde por chave, mas ainda disputa o limite do próprio provedor com quem está
  esperando uma resposta. Origem: ADR 0007.
- **Limitar os uploads.** Um arquivo de até 10 MB fica inteiro na memória enquanto chega,
  sem limite de uploads simultâneos, sem prazo de leitura do corpo e sem rate limit: 50
  clientes lentos ocupariam perto de 1 GB (estimado). Um semáforo, um prazo e a gravação
  em blocos. Origem: revisão da Fase 4.
- **Listar e apagar arquivos (`GET /v1/files`, `DELETE /v1/files/{id}`) e uma retenção
  para arquivos e lotes.** Hoje o conteúdo fica no Postgres para sempre. Origem:
  ADR 0007.

## CI

- **`actionlint` no CI.** Hoje um erro no `ci.yml` só aparece quando o
  workflow roda no GitHub. Origem: Fase 0, o workflow foi validado só como
  YAML antes do primeiro push.
