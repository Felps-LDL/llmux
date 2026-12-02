# ADR 0007 — Processamento em lote (`/v1/batches`)

- Status: aceito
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
'running'` e num `INSERT` em `usage_events`, na mesma transação. Assim, o uso do lote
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
perdidos do ADR 0006, e a coluna `unclosed_attempts`, que sobrevive a um restart.

*Correção feita no componente 3:* a primeira versão usava `attempts > 1` como o
registro na tabela. Não serve: uma linha que recebeu um `503` e foi devolvida também
tem outra tentativa, e ali a falha é conhecida.

Um timeout também pode ter sido cobrado pelo provedor e **não** entra nesse contador: a
falha é conhecida, mas a cobrança não. Vale para o caminho online também.

As regras de cada linha:

- **Só uma falha do provedor (indisponível ou sem responder) gasta tentativa**, até 5.
  Um `429` ou um circuito aberto devolve a linha sem contar: uma queda do provedor não
  pode falhar um lote que tem 24 h. Uma recusa fecha a linha na hora.
- **Depois da chamada, a gravação insiste no lugar**, em vez de devolver a mensagem à
  fila, que faria a chamada de novo.
- **Toda chamada com resultado tem o custo gravado**, com um id de uso por tentativa. Se
  duas tentativas da mesma linha respondem, a primeira a fechar dá o resultado, e as
  duas dão custo.
- **Toda operação trava o lote** (`FOR NO KEY UPDATE`) antes das linhas. É o que faz o
  último fechamento encerrar o lote e o cancelamento enxergar as linhas em execução.

### 4. Lote não passa pelo rate limit do caminho online

O rate limit por chave (ADR 0004) protege o cliente que está esperando. Um lote de mil
linhas esgotaria o limite por minuto da chave e derrubaria o tráfego online do mesmo
cliente. O freio do lote é o **prefetch da fila de lote**: 4 chamadas simultâneas por
worker. Ele limita quanto o lote ocupa de cada provedor. São quatro consumidores com
prefetch 1: o consumidor processa uma mensagem por vez, e um só com prefetch 4 faria uma
chamada e prenderia três.

**O prefetch controla a vazão, e não o total.** Sem outro teto, o lote seria o único
caminho em que uma chave gasta sem limite: nada impediria cem lotes de mil linhas.
Por isso **cada chave tem uma cota diária de linhas de lote**, separada do balde do
minuto:

- **O limite** é a coluna `batch_lines_per_day` em `api_keys`, com um padrão na config,
  como os limites do ADR 0004.
- **O consumido é a soma de `total_lines` dos lotes da chave criados no dia**, em
  `batches`, com índice em `(api_key_id, created_at)`. São duas formas descartadas: um
  contador por dia, que seria um estado a mais para manter igual aos lotes, e contar
  `batch_lines`, que leria até mil linhas por lote para o mesmo número. A consequência:
  uma retenção futura não pode apagar lotes do dia corrente, ou devolveria a cota.
- **A conferência acontece na criação do lote**, numa transação que trava a linha da
  chave. Sem a trava, dois lotes criados ao mesmo tempo leriam o mesmo saldo e
  passariam juntos. A trava é `FOR NO KEY UPDATE`, e não `FOR UPDATE`: todo `INSERT`
  que referencia a chave pega `FOR KEY SHARE`, que conflita com `FOR UPDATE`, e criar
  um lote pararia a gravação de uso. A soma é um comando separado, depois da trava,
  para enxergar o lote que a segurava.
- **O dia é o dia UTC**, e não uma janela móvel de 24 h: o cliente sabe quando a cota
  volta. **O preço é a rajada na virada:** uma chave pode gastar a cota às 23h59 e de
  novo às 00h01. Para conter custo é tolerável, porque a média diária se mantém.
- **Um lote cancelado continua contando.** Se cancelar devolvesse a cota, criar e
  cancelar em laço a anularia. A mensagem de erro da API diz isso.
- **Um lote `failed` não conta.** Ele só falha quando o broker não confirma as linhas, o
  que o cliente não controla, e o `503` manda repetir: o SDK repete sozinho, e cada
  tentativa gastaria a cota. Para isso continuar verdade, a publicação ignora a
  desconexão do cliente: senão, criar e desconectar seria o mesmo furo de criar e
  cancelar. As linhas que um worker já tiver começado antes da falha ficam fora da
  cota, um excesso limitado a um lote por queda do broker.
- **Acima da cota, a criação devolve `429`**, e nenhuma linha é gravada. A resposta leva
  `X-Should-Retry: false`, porque repetir não adianta até a virada do dia.

**Linhas, e não tokens:** os tokens de saída só são conhecidos depois da chamada, e
reservá-los exigiria acertar a conta depois, como no ADR 0004. Uma cota diária por
tokens é uma **lacuna nomeada**, no backlog.

**Toda linha precisa de `max_tokens`** (ou `max_completion_tokens`), até o limite da
chave, `batch_max_tokens_per_line`. Sem isso, uma linha geraria até o máximo do modelo,
e a cota em linhas não limitaria a saída. Uma linha fora da regra recusa o lote inteiro.
É uma diferença para a OpenAI, onde o campo é opcional.

O pior caso por dia e por chave:

```
saída   = linhas × max_tokens × preço de saída
entrada = linhas × tokens do prompt × preço de entrada
```

**A entrada é limitada por 64 KB por linha**, com uma folga: um token costuma ter vários
bytes, mas nunca menos de um, fora os poucos tokens que o provedor acrescenta por
mensagem. As tentativas multiplicam o pior caso: uma reentrega (decisão 3) ou um
fallback pode cobrar a mesma linha de novo.

**Trade-off aceito:** o lote ainda disputa o limite do *provedor* com o tráfego online.
Uma prioridade de verdade exigiria um limite global por provedor, e fica no backlog.

### 5. O resto, mais curto

- **Os arquivos ficam no Postgres**, com limite de **10 MB e 1.000 linhas**. A OpenAI
  aceita 200 MB e 50.000 linhas, mas a carga deste projeto não justifica um object
  storage, que seria uma dependência nova.
- **A saída são dois arquivos, e só existem com o lote terminado:** o das respondidas e o
  das falhas. Antes disso as linhas mudam, e duas leituras poderiam diferir.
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
  até `expires_at` fecha com `batch_expired`, inclusive as em execução: o resultado que
  chegasse depois mudaria a saída de um lote terminado. O custo dele ainda é gravado.
- **Cancelar** marca o lote como `cancelling`. Com uma mensagem por linha, as mensagens
  já enfileiradas continuam lá, e processá-las mesmo assim gastaria dinheiro num lote
  cancelado. **A passagem para `running` da decisão 3 confere o estado do lote**, na
  mesma transação, e trava o lote: sem a trava, o cancelamento poderia não
  ver uma linha que está começando e dar o lote por cancelado com ela em execução. Se o lote foi cancelado, nenhuma linha muda, e o worker dá o ack sem
  chamar o provedor. O lote passa a `cancelled` quando as linhas em andamento terminam. Uma
  linha órfã, de um worker morto, é fechada quando a mensagem dela volta. As que não
  começaram fecham com `batch_cancelled` quando o lote termina, para toda linha sem
  resposta estar na saída.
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
- **A cota por tokens**, a lacuna nomeada na decisão 4.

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
7. um lote acima da cota diária é recusado com `429`.

**Cumprido** em `internal/acceptance/batch_test.go`, com o `openai-go`, o binário do worker
morto com `SIGKILL` no meio de 4 chamadas, e só o servidor do Ollama falso. O
`openai-go` é dependência só de teste; o SDK de Python num container foi descartado,
porque exigiria um `pip install` da rede a cada CI.

## Consequências

- **Dois caminhos até o provedor**, o online e o do lote, com o mesmo router.
- **O worker deixa de ser só um gravador** e passa a precisar das chaves dos provedores.
  Na Fase 5, isso afeta os segredos do deployment dele.
- **Uma cobrança dupla possível por queda de worker**, medida pelo contador e pelas
  linhas com `unclosed_attempts > 0`.
- **Duas escritas por linha**, a de `running` e a de fechamento. É o preço de a
  cobrança dupla ser mensurável e de o cancelamento valer para as linhas já na fila.
- **Um gateway que morre entre gravar o lote e publicar as linhas** deixa um lote em
  andamento sem mensagens, que conta na cota. Ele só termina ao expirar, em 24 h.
- **O lote tem um prazo de tentativa próprio, `batch.attempt_timeout`** (5 min). Com o do
  caminho online, medido no compose com o Ollama na CPU, quatro linhas simultâneas
  disputavam a máquina, e uma passou de 60 s três vezes, gastando 4 das 5 tentativas.
  A config recusa um valor que, vezes as rotas, passe de 25 min: com 30, o RabbitMQ
  tiraria a mensagem do worker no meio da chamada.
- **A espera entre as tentativas é curta.** Ela é de cada consumidor, e a linha devolvida
  costuma ir para outro: no teste de aceitação, as 5 couberam em 4 s. Numa queda do
  provedor, o circuito aberto segura as linhas sem gastar tentativa; uma linha que
  falha sozinha não tem essa proteção.
- **O worker precisa de um período de graça maior que o padrão.** Ele termina a linha em
  mãos: o prazo da tentativa vezes as rotas, mais 10 s, mais 30 s para gravar. Um
  `SIGKILL` antes disso paga a chamada de novo.
- **Uma fila nova, `llmux.batch`**, com a mesma topologia da fila de uso: quorum,
  dead-letter e limite de entregas. Ela entra no `llm_queue_depth`.
