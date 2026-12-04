# ADR 0006 — O evento de uso quando o broker está indisponível

- Status: aceito
- Data: 2026-11-22
- Fase: 4

## Contexto

Cada pedido atendido gera um evento de uso: chave, provedor, modelo, tokens e custo. O
gateway o publica no RabbitMQ, e um worker o grava no Postgres. É assíncrono por
decisão do projeto (decisão 6): o caminho crítico da chamada não espera nada que não
seja a resposta.

Quando o evento é publicado, o pedido já terminou: a resposta foi entregue e o provedor
já cobrou o gateway. O custo saiu só no cabeçalho da resposta e nas métricas, que são
agregadas e não guardam o registro individual. **O evento é o único registro durável
desse gasto.** Perder um evento é perder um custo que já aconteceu.

A pergunta é o que fazer com o evento quando o broker está indisponível no momento da
publicação.

## Alternativas

| # | Alternativa | O que perde | Custo |
|---|---|---|---|
| 1 | Descartar e registrar no log | Todo evento enquanto o broker estiver fora | Nenhum |
| 2 | Publicar no caminho crítico e falhar o pedido sem o broker | Disponibilidade; e não desfaz nada, porque o provedor já cobrou | Latência do broker em todo pedido; viola a decisão 6 |
| 3 | Buffer em memória, publicado em segundo plano | Os eventos no buffer num restart, inclusive num deploy; os novos com o buffer cheio | Memória limitada |
| 4 | Outbox no Postgres para todo evento | Só a janela entre a resposta e o `INSERT`, num crash | Uma escrita no banco por pedido, e um caminho Postgres → RabbitMQ → Postgres |
| 5 | Buffer em memória com contingência no Postgres | Só o buffer numa morte abrupta do gateway | Dois caminhos para escrever e testar |

## Decisão

**Alternativa 5: buffer em memória, com confirmação de publicação, e contingência no
Postgres.**

1. **O pedido entrega o evento a um buffer em memória, com tamanho limitado, e segue.**
   A entrega não bloqueia nem faz I/O.
2. **Um publicador em segundo plano publica com confirmação** (*publisher confirms*). Um
   evento só é dado como entregue quando o broker confirma que o gravou. Sem a
   confirmação, ele é publicado de novo, com espera crescente entre as tentativas.
3. **A contingência é uma tabela no Postgres.** Um evento vai para ela em dois casos:
   - **o buffer está cheio**, numa queda longa do broker;
   - **o gateway está desligando e o broker não confirmou a tempo** (ver o desligamento
     abaixo).
4. **O publicador drena a contingência quando o broker volta**, em lotes, com
   `FOR UPDATE SKIP LOCKED`. Várias réplicas drenam a mesma tabela sem pegar a mesma
   linha, e uma linha só é apagada depois da confirmação.
5. **Cada evento tem um id único**, gerado no gateway. O worker grava com
   `ON CONFLICT DO NOTHING`, então um evento entregue duas vezes é gravado uma vez.

## O desligamento

O desligamento gracioso tenta o broker primeiro, e só manda para a contingência o que ele
não confirmar. Se fosse direto para a tabela, todo deploy escreveria linhas de
contingência com o RabbitMQ saudável, e o caminho degradado viraria rotina.

```
SIGTERM
 ├─ 1. para de aceitar pedidos e espera os em andamento ......... até 30 s
 │     os eventos desses pedidos entram no buffer e são publicados normalmente
 ├─ 2. publica o que restou no buffer, com confirmação .......... até 10 s
 └─ 3. grava na contingência o que não foi confirmado ........... até  5 s
                                                       pior caso:    45 s
```

- **30 s** é o `shutdownTimeout` do servidor HTTP, que já existe: uma resposta longa de LLM
  precisa desse tempo para terminar.
- **10 s para o broker:** com ele saudável, publicar e confirmar alguns milhares de eventos
  leva milissegundos. Se não confirmar em 10 s, ele não está saudável.
- **5 s para a contingência:** um `INSERT` em lote. Sem resposta do Postgres nesse prazo,
  os eventos são contados como perdidos.

**Na Fase 5, o Kubernetes manda o `SIGTERM` e espera um período de graça antes do
`SIGKILL`, que por padrão é de 30 s.** Só a etapa 1 já pode usar os 30 s inteiros. O
manifesto precisa de `terminationGracePeriodSeconds: 60`, os 45 s do pior caso com
margem: com o padrão, o `SIGKILL` cortaria o dreno no meio, e os eventos do buffer se
perderiam no caso que este desenho existe para proteger.

**Por que não a 4, que perde ainda menos:** com todo evento passando pelo Postgres, a
pergunta "por que não gravar direto na tabela de uso?" não tem boa resposta, e o broker
vira um desvio. Na 5, o banco só entra quando o broker falha, e o caminho normal fica
sem I/O nenhum além da memória.

**Por que a contingência pode ser o Postgres:** ele já é obrigatório. Sem ele, a
autenticação falha fechada, e não há pedidos para gerar eventos. A contingência não
acrescenta dependência nova.

## Critério de aceitação

A decisão só está entregue com um teste de integração que derruba o broker de propósito:

1. derrubar o RabbitMQ;
2. gerar pedidos até o buffer encher;
3. confirmar que as linhas aparecem na contingência;
4. subir o RabbitMQ;
5. confirmar que a contingência foi drenada;
6. confirmar que o worker gravou cada evento **exatamente uma vez**.

Sem esse teste, metade deste ADR é intenção.

**Cumprido** em `internal/acceptance/usage_test.go`, com as peças de verdade e o broker
derrubado por um proxy TCP. Com 60 pedidos, um buffer de 10 e um lote de 5, 45 eventos
vão para a contingência e 15 ficam na memória, e todos chegam ao Postgres uma vez só.
O teste também republica 10 eventos já gravados e exige a dead-letter vazia: a chave
primária sozinha já impede a linha duplicada, e é o `ON CONFLICT` que faz uma
reentrega ser um sucesso, e não uma violação de integridade mandada à dead-letter.

## Consequências

- **Perda possível, medida só em parte:** os eventos que falham também na gravação da
  contingência incrementam um contador, para um alerta. Os que estão no buffer numa
  morte abrupta do gateway (`kill -9`, falta de memória) somem sem contagem: quem
  contaria morreu junto.

  *Correção feita na Fase 5:* a primeira versão dizia que todo evento perdido
  incrementava o contador.
- **Entrega pelo menos uma vez (*at-least-once*), nunca "exatamente uma vez".** Um evento
  pode ser publicado duas vezes (a confirmação se perdeu, mas a mensagem chegou) ou
  entregue duas vezes (o worker gravou e morreu antes do ack). O consumidor idempotente
  é obrigatório, e não um extra.
- **A ordem dos eventos não é garantida.** Eventos drenados da contingência chegam
  depois de eventos mais novos. Nada no consumo depende da ordem: cada evento é um
  registro independente.
- **Dois caminhos de publicação**, o normal e o da contingência, cada um com os próprios
  testes, inclusive com o broker derrubado de propósito.
- **O tamanho do buffer é um compromisso.** Maior segura uma queda mais longa sem tocar
  no banco, mas perde mais numa morte abrupta.
- **O worker de uso consome com prefetch 1.** A primeira versão usava 20. Quando o worker
  cai, toda mensagem sem ack ganha uma entrega, e não só a que o derrubou: medido no
  RabbitMQ 4.4, sete quedas com prefetch 20 mandaram 10 de 10 mensagens para a
  dead-letter, e com prefetch 1, uma. Um worker reiniciando por falta de memória tinha o
  mesmo efeito. O preço, com um handler de 1 ms: 210 mensagens/s por worker, em vez de
  665. Acima disso, sobem réplicas.
