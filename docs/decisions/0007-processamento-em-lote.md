# ADR 0007 — Processamento em lote (`/v1/batches`)

- Status: aceito, com o orçamento da decisão 4 a confirmar
- Data: 2026-11-30
- Fase: 4

## Contexto

Parte do tráfego de LLM não tem ninguém esperando: classificar mil tickets, resumir os
documentos do dia, gerar avaliações. Esse trabalho não precisa de streaming nem de
latência baixa, e não deve disputar o caminho síncrono com quem está esperando. É o
segundo e último lugar onde o projeto aceita assincronia (decisão 6).

A decisão 1 vale aqui também: o cliente usa o SDK da OpenAI e troca só a `base_url`. No
SDK, um lote não é um pedido só. São três etapas:

1. `files.create(purpose="batch")` envia um JSONL, uma linha por pedido, cada uma com
   um `custom_id`;
2. `batches.create(input_file_id, endpoint="/v1/chat/completions",
   completion_window="24h")`;
3. `batches.retrieve(id)` até o fim, e então `files.content(output_file_id)`.

**Sem `/v1/files`, o SDK não consegue criar um lote.** Um `/v1/batches` com os pedidos
no corpo seria mais simples, mas não seria a API da OpenAI.

## Decisões

### 1. A unidade da fila é a linha, e não o lote

| | Uma mensagem por lote | **Uma mensagem por linha** |
|---|---|---|
| Duração da mensagem sem ack | O lote inteiro: mil chamadas de LLM | Uma chamada |
| Prazo do RabbitMQ (`consumer_timeout`, 30 min, medido no 4.4) | Um lote longo estoura, o canal é fechado e o lote **inteiro** volta para a fila, para recomeçar do zero | Uma chamada leva segundos |
| Paralelismo | Um worker por lote | As linhas se espalham por todos os workers |
| Reentrega depois de uma queda | Refaz o lote, e paga de novo o que já tinha sido feito | Refaz uma linha |

O estado de cada linha fica no Postgres, e a mensagem só carrega `(batch_id, linha)`.

### 2. O worker grava o resultado e o uso na mesma transação

O resultado da linha e o evento de uso vão juntos, num `UPDATE ... WHERE status =
'pending'` e num `INSERT` em `usage_events`, na mesma transação. Assim, o uso do lote
não passa pela fila de uso: uma transação do Postgres já garante "os dois ou nenhum",
sem precisar de ADR 0006 nenhum.

### 3. A chamada ao provedor não é idempotente: a cobrança dupla é aceita e medida

Se o worker chama o provedor e cai antes do commit, a linha volta para a fila, e o
provedor é chamado e cobrado **duas vezes**. A idempotência protege o registro, e não o
gasto. Fazer melhor exigiria que o provedor aceitasse uma chave de idempotência, e
nenhum dos três aceita.

Para "medida" ser verdade, a chamada precisa deixar rastro antes de acontecer. Sem
isso, um worker que morre entre a chamada e o commit não deixa sinal nenhum. Por isso
**cada linha é processada em duas transações:**

1. **Antes de chamar o provedor**, a linha passa de `pending` para `running`, com
   `attempts = attempts + 1`, e a transação é confirmada.
2. **Depois**, a linha fecha com o resultado (`completed` ou `failed`) e o evento de
   uso, numa transação só.

Uma linha que o worker encontra já em `running` teve uma tentativa que chamou, ou pode
ter chamado, o provedor sem fechar. Ela incrementa
`llm_batch_possible_double_charges_total`, no mesmo espírito do contador de eventos
perdidos do ADR 0006. O registro também fica na tabela: uma linha com `attempts > 1`
é uma cobrança possivelmente duplicada, consultável depois de o contador zerar num
restart.

### 4. Lote não passa pelo rate limit do caminho online

O rate limit por chave (ADR 0004) protege o cliente que está esperando. Um lote de mil
linhas esgotaria o limite por minuto da chave e derrubaria o tráfego online do mesmo
cliente. O freio do lote é o **prefetch da fila de lote**: 4 chamadas simultâneas por
worker. Ele limita quanto o lote ocupa de cada provedor.

**O prefetch controla a vazão, e não o total.** Sem outro teto, o lote seria o único
caminho em que uma chave gasta sem limite: nada impediria cem lotes de mil linhas.
Por isso **cada chave tem um orçamento diário de linhas de lote**, separado do balde do
minuto:

- **Uma coluna nova em `api_keys`, `batch_lines_per_day`**, com um padrão na config,
  como os limites do ADR 0004.
- **A conferência acontece na criação do lote**, numa transação que trava a linha da
  chave (`SELECT ... FOR UPDATE`). Sem a trava, dois lotes criados ao mesmo tempo
  leriam o mesmo saldo e passariam juntos.
- **O dia é o dia UTC.** Uma janela móvel de 24 h seria mais justa, mas ninguém
  consegue prever "quando meu saldo volta" com ela.
- **Um lote cancelado continua contando.** Devolver o saldo das linhas não processadas
  é possível, mas criar e cancelar é exatamente o padrão que um teto precisa
  aguentar.
- **Acima do orçamento, a criação devolve `429`**, e nenhuma linha é gravada.

**Linhas, e não tokens:** os tokens de saída só são conhecidos depois da chamada, e
reservá-los pelo `max_tokens`, como o ADR 0004 faz, exigiria acertar a conta depois.
O teto de linhas limita o número de chamadas, mas não o tamanho de cada uma: uma linha
sem `max_tokens` pode gerar até o máximo do modelo. **Essa é uma lacuna nomeada**, e o
orçamento por tokens fica no backlog.

**Trade-off aceito:** o lote ainda disputa o limite do *provedor* com o tráfego online.
Uma prioridade de verdade exigiria um limite global por provedor, e fica no backlog.

### 5. O resto, mais curto

- **Os arquivos ficam no Postgres**, com limite de **10 MB e 1.000 linhas**. A OpenAI
  aceita 200 MB e 50.000 linhas, mas a carga deste projeto não justifica um object
  storage, que seria uma dependência nova.
- **O arquivo de saída não é gravado.** Ele é montado das linhas a cada leitura. Os
  resultados já estão no banco, e uma cópia teria que ser mantida em sincronia.
- **A saída é determinística:** as linhas saem ordenadas pelo índice de entrada, e
  nunca pela ordem de conclusão. Cada resultado é gravado como bytes prontos, e não
  como `jsonb`, que reordena as chaves. O id de cada linha (`batch_req_...`) é gerado
  na criação. Duas leituras do mesmo arquivo dão bytes idênticos.
- **A criação é síncrona:** valida o arquivo inteiro, grava as linhas e publica uma
  mensagem por linha, com confirmação. Com o broker fora, o pedido devolve `503`, e o
  lote fica `failed`. Aqui não tem contingência: o cliente está esperando a resposta e
  pode repetir, ao contrário do evento de uso, que não tinha ninguém para repetir.
- **`completion_window` só aceita `"24h"`**, como a OpenAI. Uma linha que não termina
  até `expires_at` vira `expired`.
- **Cancelar** marca o lote como `cancelling`. Com uma mensagem por linha, as mensagens
  já enfileiradas continuam lá, e processá-las mesmo assim gastaria dinheiro num lote
  cancelado. **A passagem para `running` da decisão 3 confere o estado do lote**, num
  `UPDATE` só. Se o lote foi cancelado, nenhuma linha muda, e o worker dá o ack sem
  chamar o provedor. A conferência custa zero leituras a mais, porque a escrita já
  existia. O lote passa a `cancelled` quando as linhas em andamento terminam. A
  escolha final é do componente 3.
- **Cada lote pertence a uma chave.** Outra chave recebe `404`, e não `403`: um `403`
  confirmaria que o id existe.
- **Só `/v1/chat/completions` sem streaming** é aceito como `endpoint`.
- **O worker passa a carregar a config de provedores e o router**, com fallback e
  breaker. Ele vira o segundo consumidor do router.

## Fora desta decisão

- **A Batch API dos próprios provedores**, que dá 50% de desconto. Usá-la exigiria um
  adaptador de lote por provedor. O custo registrado é o preço cheio, porque é o que o
  gateway paga.
- **Listar arquivos e apagá-los** (`GET /v1/files`, `DELETE`), e a retenção dos lotes.
  Vão para o backlog.
- **O orçamento por tokens**, a lacuna nomeada na decisão 4.

## Critério de aceitação

Um teste com o SDK da OpenAI de verdade, apontado para o gateway:

1. envia um JSONL de N linhas e cria o lote;
2. espera o fim e lê o arquivo de saída: N linhas, cada `custom_id` uma vez;
3. uma linha com um provedor que falha sempre vai para o arquivo de erros, e não
   derruba o lote;
4. um worker derrubado no meio do lote não deixa linhas presas, e o resultado continua
   com cada `custom_id` uma vez;
5. outra chave não enxerga o lote;
6. duas leituras do arquivo de saída dão bytes idênticos;
7. um lote acima do orçamento diário é recusado com `429`.

## Consequências

- **Dois caminhos até o provedor**, o online e o do lote, com o mesmo router.
- **O worker deixa de ser só um gravador** e passa a precisar das chaves dos provedores.
  Na Fase 5, isso afeta os segredos do deployment dele.
- **Uma cobrança dupla possível por queda de worker**, medida pelo contador e pelas
  linhas com `attempts > 1`.
- **Duas escritas por linha**, a de `running` e a de fechamento. É o preço de a
  cobrança dupla ser mensurável e de o cancelamento valer para as linhas já na fila.
- **Uma fila nova, `llmux.batch`**, com a mesma topologia da fila de uso: quorum,
  dead-letter e limite de entregas. Ela entra no `llm_queue_depth`.
