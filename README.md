# Pagamento assíncrono de boletos

Monólito modular em Java 21 e Spring Boot 3.5.16. A consulta de boletos é síncrona e usa somente dados fictícios. A infraestrutura inicializa PostgreSQL e Kafka. A consulta não persiste dados nem publica mensagens.

- [Guia de desenvolvimento](AGENTS.md)
- [Escopo e critérios de aceite](docs/specs/001-fundacao/spec.md)
- [Plano e verificações](docs/specs/001-fundacao/plan.md)

## Documentação de referência

- [RFC-001 v1.1](docs/RFC.md) — decisões de arquitetura, regras e testes.
- [OpenAPI v1.1.0](docs/contracts/openapi.yaml) — interface REST.
- [AsyncAPI v1.1.0](docs/contracts/asyncapi.yaml) — mensagens e tópicos Kafka.
- [Desenho do Excalidraw em PNG](docs/diagrams/arquitetura.png) — arquitetura, fluxos da Saga e modelo de dados.

Nos fluxos do desenho, leia `payment.command` como `payment.commands`, conforme o AsyncAPI. A RFC define as transições e os contratos definem as interfaces.

## Executar localmente

Use JDK 21, Docker Compose v2 e acesso à internet na primeira execução. O Maven Wrapper 3.3.4 baixa o Maven 3.9.11. Execute na raiz do repositório, com as portas 5432, 9092, 8080 e 8081 livres.

```sh
./mvnw -v
./mvnw test
docker compose config -q
docker compose up -d --wait
./mvnw verify
./mvnw spring-boot:run
```

Confira se o primeiro comando mostra Java 21. O teste de configuração dispensa serviços externos. A fase verify exige as duas dependências reais e aplica migrations. Use apenas um banco local dedicado. O Spring Web mantém o processo HTTP ativo na porta 8080. Uma resposta 404 na raiz é esperada.

O Compose publica as portas apenas em loopback. Por padrão, a aplicação usa PostgreSQL 16.16 em `jdbc:postgresql://localhost:5432/boleto_payment` e Kafka 3.9.1 em `localhost:9092`. Para alterar as conexões, exporte `DB_URL`, `DB_USER`, `DB_PASSWORD` e `KAFKA_BOOTSTRAP_SERVERS` conforme necessário. As credenciais padrão são fictícias. O PostgreSQL inicializa o usuário e a senha somente no primeiro uso do volume.

## Conferir o ambiente

Em outro terminal, verifique os serviços, os schemas e os tópicos.

```sh
docker compose ps
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dn" -c "SELECT version, success FROM flyway_schema_history"'
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

As migrations V1, V2, V3 e V4 devem aparecer uma vez cada com sucesso. Confira os schemas `payment`, `balance` e `settlement`. Os tópicos `payment.commands`, `balance.commands`, `settlement.commands` e `saga.results` devem ter três partições e uma réplica cada. O broker único não tolera a perda do nó. Encerre a aplicação com Ctrl+C e use `docker compose stop` para preservar os volumes.

## Evidências do incremento 001

Em 16/12/2026, com JDK 21, Maven 3.9.11 e Docker Compose v5.8.1, `docker compose config -q` passou e `docker compose ps` mostrou PostgreSQL 16.16 e Kafka 3.9.1 saudáveis.

`mvn clean verify` concluiu com sucesso. Os três testes passaram sem falhas, erros ou testes ignorados.

- KafkaConfigurationTest verificou a idempotência do produtor, acks=all e o auto-commit desativado.
- FoundationIT iniciou a aplicação duas vezes. O Flyway aplicou a V1 uma vez e os três schemas mantiveram seus identificadores.
- KafkaTopicsIT confirmou os mesmos IDs dos quatro tópicos após reiniciar o contexto Kafka, com três partições e uma réplica cada.

A consulta direta ao PostgreSQL confirmou os três schemas e uma única V1 bem-sucedida. A CLI do Kafka confirmou a topologia dos quatro tópicos. Os testes reiniciaram os contextos Spring e mantiveram os contêineres em execução.

## 002 — Consulta de boleto

[Especificação](docs/specs/002-boleto/spec.md) · [Plano](docs/specs/002-boleto/plan.md)

Com a aplicação em execução, use o vetor bancário sintético da RFC.

```sh
curl -i http://localhost:8080/boletos/consulta \
  -H 'Content-Type: application/json' \
  -d '{"codigo":"00191234546789012345767890123457916660000030000"}'
```

A resposta 200 contém o código de barras de 44 dígitos, Empresa Simulada, R$ 300,00 e vencimento em 20/12/2026. Envie o código como texto para preservar zeros iniciais. Formato inválido retorna 400. DV ou regra inválida retorna 422. Ambos usam application/problem+json.

Boleto.normalize mantém os DVs da representação original. Boleto.validate verifica os campos ou blocos, recompõe o código, confere o DV geral e devolve dados imutáveis. O vencimento bancário assume o ciclo de 22/02/2025. Referências e valores bancários abertos simulam R$ 100,00. A consulta não confirma registro ou possibilidade de pagamento real.

Em 16/12/2026, `mvn test` passou com 16 testes. `mvn clean verify` passou com os mesmos 16 e mais 17 de integração. O incremento acrescentou 15 testes de domínio e 15 de MVC, cobrindo os nove vetores da RFC. O JAR também respondeu 200, 400 e 422 em chamadas HTTP locais.

## 003 — Solicitação e acompanhamento do pagamento

[Especificação](docs/specs/003-payment/spec.md) · [Plano](docs/specs/003-payment/plan.md)

Use o Compose local e apenas uma instância da aplicação. Com o servidor iniciado, envie dados sintéticos. Guarde a chave para repetir a operação.

```sh
KEY=$(uuidgen)
curl -i http://localhost:8080/pagamentos \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" \
  -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"00191234546789012345767890123457916660000030000"}'
```

A primeira resposta é 202 com status RECEBIDO. Copie o sagaId ou use o caminho de Location.

```sh
curl -i "http://localhost:8080/pagamentos/SEU_SAGA_ID"
```

- Repita o curl de criação mantendo KEY para receber 200 com o mesmo sagaId. Espaços, pontos e hífens são equivalentes. Trocar pela representação de 44 dígitos com a mesma chave gera 409. Uma chave nova cria uma operação distinta.
- Com uma chave nova, use `00191234556789012345767890123457916660000030000`. O formato válido permite 202. O DV incorreto provoca REJEITADO com INVALID_CHECK_DIGIT no GET. Formato inválido, valor informado pelo cliente ou falta de chave retornam 400.
- Com saldo suficiente, a Saga passa por LIQUIDACAO_ENVIADA. Consulte as contas do 004 e a configuração do simulador do 005.

### Persistência e entrega

A V2 cria seis tabelas em payment. O PostgreSQL arbitra a chave global com UNIQUE e ON CONFLICT. O hash preserva os DVs e a representação original. O GET lê um único snapshot. A transição exige versão, estado e step esperados. Um conflito desfaz a transação inteira, incluindo a Inbox, antes da reavaliação.

O publisher local verifica pendências a cada 200 ms (payment.poll-ms), envia o envelope v1 com chave sagaId e aguarda o ACK fora da transação SQL. Reenvios mantêm messageId. A validação usa payment-command-consumer e o orquestrador usa saga-result-consumer. O consumidor confirma cada registro após commit. Duplicatas são esperadas. Os resultados de validação são conferidos contra o evento durável do próprio Payment.

Cada ciclo de publicação tem até três tentativas com espera de 1 e 2 segundos. SUSPENDED preserva o evento e sinaliza recuperação no step ainda aberto. O consumidor interrompe o container afetado diante de mensagem inválida ou esgotamento das tentativas técnicas. Não há DLQ automática. O 006 automatiza apenas a reconciliação de liquidação.

### Verificação local

Execute `mvn clean verify` com o Compose saudável e sem outra instância da aplicação. Os testes usam identificadores novos, escrevem dados sintéticos no banco e publicam nos tópicos reais. Use ambiente dedicado. Preserve banco e Kafka juntos para manter a correspondência entre eventos e operações.

Em 16/12/2026 passaram 26 testes unitários e 25 de integração. PaymentIT cobre concorrência, 409, validação assíncrona, redelivery, rollback de Inbox, versão obsoleta, ACK tardio e registro de falhas do publisher. A suspensão foi testada exercitando diretamente a gravação das tentativas, sem derrubar o broker. Em verificação HTTP separada, após reiniciar o JAR, o GET conservou o resultado e o POST repetido retornou 200 com o mesmo identificador.

Para inspecionar a operação sem expor os dados do boleto, execute estas consultas no banco local substituindo o UUID.

```sql
SELECT id, category, step_number, previous_status, new_status, event_type, reason
FROM payment.saga_transitions WHERE saga_id = '<UUID>' ORDER BY id;

SELECT event_type, topic, status, attempts, last_error
FROM payment.outbox_events WHERE saga_id = '<UUID>' ORDER BY created_at;
```

## Monitorar o Kafka

O Compose inicia o Kafbat Kafka UI em [localhost:8081](http://localhost:8081). O painel é local, sem login e em modo somente leitura. Aguarde o cluster `boleto-local` ficar ONLINE. Para iniciar o painel e seu broker, use `docker compose up -d kafka-ui`. Para parar apenas o painel, use `docker compose stop kafka-ui`.

- Em **Topics**, selecione um tópico e abra **Messages**. A chave da mensagem é o sagaId. Acompanhe a validação em `payment.commands`, o resultado em `saga.results`, o pedido de reserva em `balance.commands`, a resposta em `saga.results` e a intenção de liquidação em `settlement.commands`.
- Em **Consumer Groups**, consulte membros e lag de `payment-command-consumer`, `saga-result-consumer`, `balance-command-consumer` e `settlement-command-consumer`. Lag zero indica que o grupo alcançou os offsets disponíveis. A conclusão do pagamento deve ser consultada pelo GET.

O painel usa o endereço interno `kafka:29092`. A aplicação no Mac continua usando `localhost:9092`. A interface permite visualizar os payloads, portanto use somente dados fictícios.

## 004 — Balance

[Especificação](docs/specs/004-balance/spec.md) · [Plano](docs/specs/004-balance/plan.md)

A V3 cria quatro tabelas e duas contas fictícias. Os saldos iniciais só são inseridos pela migration. Reiniciar a aplicação preserva as movimentações. Pare qualquer versão anterior da aplicação antes de iniciar esta versão. Um grupo novo lê desde o início do log retido. Pedidos antigos em balance.commands podem afetar essas contas ou resultar em ACCOUNT_NOT_FOUND.

| contaId | Disponível inicial | Reservado inicial |
|---|---:|---:|
| 12b2d3e4-1234-4567-8901-123456789012 | R$ 1.000,00 | R$ 0,00 |
| 12b2d3e4-1234-4567-8901-123456789013 | R$ 50,00 | R$ 0,00 |

Use o POST do 003 com o boleto de R$ 300,00 e uma chave nova para cada conta. Consulte o caminho retornado no header Location.

- Com R$ 1.000,00 iniciais, ficam R$ 700,00 disponíveis e R$ 300,00 reservados. O histórico registra SALDO_RESERVADO. A mesma transação de Payment grava o identificador da reserva, LIQUIDACAO_ENVIADA, o step LIQUIDAR em execução e SettlePayment. O 005 consome esse comando. Enquanto o resultado for desconhecido, a reserva permanece ativa.
- Com R$ 50,00, o GET retorna REJEITADO, step 2 em FALHA e INSUFFICIENT_BALANCE. O saldo não muda. Uma conta inexistente gera ACCOUNT_NOT_FOUND.

Para conferir as contas e os resultados sem exibir os envelopes, execute no PostgreSQL local:

```sql
SELECT id, available_balance, reserved_balance FROM balance.accounts
WHERE id IN ('12b2d3e4-1234-4567-8901-123456789012', '12b2d3e4-1234-4567-8901-123456789013');
SELECT id, amount, status FROM balance.reservations WHERE saga_id = '<UUID>';
SELECT message_type, outcome, reason FROM balance.processed_messages WHERE saga_id = '<UUID>';
SELECT event_type, status, attempts FROM balance.outbox_events WHERE saga_id = '<UUID>';
```

### Garantias e limites

O grupo balance-command-consumer processa cada comando em transação local com Inbox, lock de conta, efeito e Outbox. O publisher compartilhado envia o resultado após commit, sem segurar o lock. A Inbox preserva a primeira decisão de reserva inclusive em rejeições. Um novo messageId equivalente recebe uma nova resposta com a mesma decisão. Uma repetição do mesmo messageId não cria outra resposta. Divergências ficam registradas como CONFLICT na Inbox, sem evento de rejeição. Falha técnica desfaz a transação.

ConfirmBalance reduz apenas o reservado. ReleaseBalance devolve o reservado ao disponível. A reserva só pode sair de RESERVED uma vez. Balance confia nos comandos internos do orquestrador. Payment dispara confirmação ou liberação somente após um resultado conclusivo de Settlement.

### Evidências de execução

Em 16/12/2026, com PostgreSQL e Kafka isolados, `mvn test` passou em 33 testes e `mvn clean verify` passou nos mesmos 33 mais 34 de integração. BalanceIT verificou a espera real por lock via pg_blocking_pids, disputa de saldo, concorrência entre comandos, rollback e repetições. PaymentIT verificou o fluxo Kafka até a intenção de liquidação, rejeição e redelivery. Uma verificação adicional com o participante isolado publicou comandos repetidos pelo Kafka e conferiu BalanceConfirmed e BalanceReleased sem simular resultados de Settlement.

## 005 — Liquidação simulada e compensação

[Especificação](docs/specs/005-settlement/spec.md) · [Plano](docs/specs/005-settlement/plan.md)

A V4 cria settlements, processed_messages e outbox_events no schema settlement. O grupo settlement-command-consumer lê settlement.commands. Na primeira execução, comandos retidos do 004 podem avançar Sagas antigas e consumir ou devolver suas reservas fictícias. Use uma única versão da aplicação por ambiente.

### Reproduzir T05 e T03

Por padrão, novas liquidações simuladas têm sucesso. Para habilitar uma falha definitiva apenas para o código canônico de arrecadação M11 da RFC, inicie a aplicação desta forma:

```sh
docker compose up -d --wait
SETTLEMENT_FAILURE_BARCODE=81880000003000012341234567890123456789012345 mvn spring-boot:run
```

Em outro terminal, com pelo menos R$ 300 disponíveis na conta, execute o cenário de compensação:

```sh
curl -i http://localhost:8080/pagamentos \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"81880000003000012341234567890123456789012345"}'
```

Consulte o caminho de Location pelo GET do 003 até COMPENSADO. Depois repita o POST bancário do 003 com uma nova chave. Esse segundo boleto deve chegar a CONCLUIDO. Cada POST retorna 202 antes da decisão. A variável afeta apenas decisões novas. Reiniciar sem ela restaura o padrão de sucesso.

| Cenário | Histórico após LIQUIDACAO_ENVIADA | Evidência exigida | Efeito final |
|---|---|---|---|
| T05 | COMPENSANDO → COMPENSADO | SettlementFailed e BalanceReleased | Saldo inicial restaurado, step 5 com sucesso, causa SETTLEMENT_FAILED preservada |
| T03 | LIQUIDADO → CONCLUIDO | PaymentSettled e BalanceConfirmed | Débito único, step 4 com sucesso |

### Idempotência e consulta

Uma única transação grava Inbox, decisão e Outbox. Apenas o vencedor do INSERT por saga_id executa o simulador. Redelivery do mesmo messageId não cria resposta adicional. Um novo ID para a mesma operação recupera o resultado persistido, inclusive o instante original. Mudar valor ou barcode para a mesma Saga registra CONFLICT sem nova movimentação.

QuerySettlement usa o sagaId do envelope e payload vazio. A resposta SettlementStatusReported informa o estado salvo mesmo com a publicação original pendente. NOT_FOUND não cria registro. PROCESSING e NOT_FOUND mantêm a Saga pendente sem liberar saldo. Payment só aceita um resultado de consulta vinculado a um comando próprio. O 006 agenda a consulta em caso de timeout no step 3. O simulador local normalmente conclui na mesma transação. PROCESSING foi testado com um registro controlado.

```sql
SELECT id, status, amount, failure_reason, settled_at
FROM settlement.settlements WHERE saga_id = '<UUID>';
SELECT event_type, status, attempts FROM settlement.outbox_events
WHERE saga_id = '<UUID>' ORDER BY created_at;
```

### Evidências de 16/12/2026

No Compose isolado, `mvn clean verify` passou em 36 testes unitários e 44 de integração. SettlementIT cobriu concorrência, consultas antes da publicação, divergência, rollback e preservação da decisão. PaymentIT cobriu os dois caminhos com Kafka e PostgreSQL, redelivery e respostas de consulta. Os testes de espera por consulta usaram fixtures transacionais sem agendador.

Com o JAR e HTTP real, os dois POSTs retornaram 202 RECEBIDO. A conta iniciou com R$ 1.000,00. Na falha de R$ 300,00 o GET chegou a COMPENSADO com R$ 1.000,00 disponíveis. No sucesso de R$ 300,00 o GET chegou a CONCLUIDO com R$ 700,00 disponíveis. O reservado terminou zerado nos dois casos. Os históricos e os ACKs de publicação foram conferidos no PostgreSQL.

## 006 — Cenário B: liquidação efetuada com resposta atrasada

[Especificação](docs/specs/006-reconciliation/spec.md) · [Plano](docs/specs/006-reconciliation/plan.md)

Use uma única instância e uma conta fictícia com pelo menos R$ 300 disponíveis. O atraso é desativado por padrão. Para reproduzir o caso, inicie o ambiente sem configurar falha definitiva para este mesmo boleto.

```sh
docker compose up -d --wait
SETTLEMENT_DELAY_RESPONSE_BARCODE=81610000003000012341234567890123456789012345 mvn spring-boot:run
```

Em outro terminal, envie uma única solicitação e acompanhe o caminho de Location com o GET do 003.

```sh
curl -i http://localhost:8080/pagamentos \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"81610000003000012341234567890123456789012345"}'
```

O Settlement grava SETTLED e posterga a primeira publicação de PaymentSettled em 30 s (SETTLEMENT_RESPONSE_DELAY_MS=30000). A consulta e os demais eventos continuam fluindo. No Kafka UI, filtre pela chave sagaId. Em settlement.commands deve haver SettlePayment seguido de QuerySettlement. Em saga.results procure SettlementStatusReported, BalanceConfirmed e depois a resposta original tardia. O GET pode passar rapidamente pela pendência. Confira também o histórico do 003.

O scheduler de Payment verifica a cada segundo o prazo de 10 s contado da intenção de liquidação. Ao vencer, mantém LIQUIDACAO_ENVIADA e a reserva, registra SETTLEMENT_OUTCOME_UNKNOWN e envia a consulta via Outbox. A decisão, o contador e o prazo usam a mesma transação e a versão da Saga. Na reinicialização, prazos vencidos continuam elegíveis.

Há até três consultas com prazo de 5 s cada e intervalos de 1 s e 2 s antes das repetições. Uma consulta PENDING ou SUSPENDED não é duplicada. PROCESSING e NOT_FOUND mantêm a espera. Após o limite, o GET indica recoveryRequired=true e o step 3 registra RECONCILIATION_RETRY_EXHAUSTED. A resposta conclusiva tardia ainda pode resolver a pendência. Timeout nunca gera outra liquidação nem libera saldo.

```sql
SELECT attempts, status, failure_reason, reconciliation_required, recovery_required,
       deadline_at, next_attempt_at
FROM payment.saga_steps WHERE saga_id = '<UUID>' AND step_number = 3;

SELECT event_type, count(*) FROM payment.outbox_events
WHERE saga_id = '<UUID>' GROUP BY event_type;
```

Os limites locais são payment.settlement-timeout-ms, payment.query-timeout-ms e payment.reconciliation-poll-ms. Para seguir a operação nos logs, use sagaId e correlationId. Os eventos incluem SETTLEMENT_TIMEOUT, RECONCILIATION_REQUESTED, QUERY_TIMEOUT, RECONCILIATION_PENDING, RECONCILIATION_RETRY_EXHAUSTED, RECONCILIATION_RESOLVED e LATE_SETTLEMENT_RESULT.

### Limites do recorte aprovado

A automação cobre apenas o step 3. A reexecução de comandos lógicos dos steps 1, 2, 4 e 5 da RFC §10 foi adiada. Após uma falha de comunicação, esses steps podem permanecer pendentes, inclusive em LIQUIDADO ou COMPENSANDO. Continuam os retries de transporte existentes. Não há reativação automática de Outbox suspenso, scripts administrativos ou recuperação genérica. A queda entre ACK e gravação de PUBLISHED e a indisponibilidade total do broker não foram injetadas neste incremento.

### Evidência de reinício

Em Compose isolado, o JAR foi encerrado após SETTLED, com PaymentSettled ainda PENDING. O prazo expirou com a aplicação parada. No reinício, o GET passou de LIQUIDACAO_ENVIADA a CONCLUIDO antes da publicação original. Após a chegada tardia havia um SettlePayment, um QuerySettlement, um ConfirmBalance e nenhum ReleaseBalance. A conta terminou com R$ 700 disponíveis e zero reservado sobre R$ 1.000 iniciais. Os logs verificados no reinício não continham o boleto, a conta ou a chave de idempotência do teste.
