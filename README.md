# Pagamento assíncrono de boletos

Monólito modular em Java 21 e Spring Boot 3.5.16. A consulta é síncrona. O cliente solicita o pagamento e acompanha a operação pelo `sagaId`. Todos os dados e efeitos financeiros são fictícios.

| Módulo | Responsabilidade |
|---|---|
| Boleto | Normalização, DVs e dados determinísticos compartilhados pela consulta e pela validação assíncrona |
| Payment | API, idempotência, orquestração, histórico e reconciliação |
| Balance | Reserva, confirmação e liberação de saldo |
| Settlement | Liquidação simulada e consulta da decisão persistida |

## Documentação de referência

- [RFC-001 v1.1](docs/RFC.md) — decisões de arquitetura, regras e testes.
- [OpenAPI v1.1.0](docs/contracts/openapi.yaml) — interface REST.
- [AsyncAPI v1.1.0](docs/contracts/asyncapi.yaml) — mensagens e tópicos Kafka.
- [Desenho do Excalidraw em PNG](docs/diagrams/arquitetura.png) — arquitetura, fluxos da Saga e modelo de dados.
- [Especificações e planos](docs/specs/) · [Validação final](docs/specs/007-validacao/spec.md) · [Guia de desenvolvimento](AGENTS.md)

Nos fluxos do desenho, leia `payment.command` como `payment.commands`, conforme o AsyncAPI. A RFC define as transições e os contratos definem as interfaces.

## Executar localmente

Use JDK 21, Docker Compose v2 e acesso à internet na primeira execução. O Maven Wrapper 3.3.4 baixa o Maven 3.9.11. Execute na raiz do repositório, com as portas 5432, 9092, 8080 e 8081 livres.

Os exemplos usam curl e uuidgen. Com Maven instalado, substitua `./mvnw` por `mvn` se preferir. Confira Java 21 com `./mvnw -v` e valide o Compose com `docker compose config -q`.

O Compose publica as portas apenas em loopback. Por padrão, a aplicação usa PostgreSQL 16.16 em `jdbc:postgresql://localhost:5432/boleto_payment` e Kafka 3.9.1 em `localhost:9092`. Para alterar as conexões, exporte `DB_URL`, `DB_USER`, `DB_PASSWORD` e `KAFKA_BOOTSTRAP_SERVERS` conforme necessário. As credenciais padrão são fictícias. O PostgreSQL inicializa o usuário e a senha somente no primeiro uso do volume.

| Variável | Padrão local |
|---|---|
| DB_USER / DB_PASSWORD | boleto / boleto_local |
| SETTLEMENT_FAILURE_BARCODE | vazio, sucesso por padrão |
| SETTLEMENT_DELAY_RESPONSE_BARCODE | vazio, sem atraso |
| SETTLEMENT_RESPONSE_DELAY_MS | 30000 |

## Testes e cenário C — Redelivery

Pare a aplicação e libere as portas antes de iniciar. Use um projeto Compose exclusivo para testes e as conexões locais padrão. Os testes escrevem no banco e consomem mensagens reais. Confira se as variáveis de conexão apontam para o ambiente de testes.

```sh
./mvnw test
docker compose -p boleto-testes up -d --wait postgres kafka
./mvnw clean verify
```

`test` executa 36 testes unitários. `verify` inclui também 47 integrações. Relatórios em `target/surefire-reports` e `target/failsafe-reports`. Para repetir apenas a integração do cenário C, mantenha a infraestrutura de testes ativa e execute

```sh
./mvnw verify '-Dit.test=PaymentIT#kafkaRedeliveryAndNewCommandIdKeepOneReservation'
```

O teste envia novamente o mesmo ReserveBalance pelo Kafka e depois uma cópia com novo messageId. A Inbox descarta a duplicata técnica. A cópia equivalente recebe a decisão persistida com a mesma reserva. [PaymentIT](src/test/java/br/com/boleto/payment/PaymentIT.java) verifica uma liquidação e um único débito. A suíte completa também cobre confirmação, liberação e liquidação repetidas. A demonstração reproduz a entrega duplicada sem forçar uma queda física entre commit e offset.

Libere as portas com `docker compose -p boleto-testes stop`. Os volumes de testes ficam preservados.

## Iniciar a demonstração

Use um projeto Compose novo para obter os saldos abaixo. No terminal 1, habilite as duas simulações para códigos distintos.

```sh
export COMPOSE_PROJECT_NAME=boleto-demo
docker compose up -d --wait
export SETTLEMENT_FAILURE_BARCODE=81880000003000012341234567890123456789012345
export SETTLEMENT_DELAY_RESPONSE_BARCODE=81610000003000012341234567890123456789012345
./mvnw spring-boot:run
```

No terminal 2, execute `export COMPOSE_PROJECT_NAME=boleto-demo` e use esse terminal para os próximos comandos. Para repetir com volumes novos, escolha o mesmo nome inédito nos dois terminais. Reiniciar preserva as decisões e os saldos.

## Conferir o ambiente

Em outro terminal, verifique os serviços, os schemas e os tópicos.

```sh
docker compose ps
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dn" -c "SELECT version, success FROM flyway_schema_history"'
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

As migrations V1, V2, V3 e V4 devem aparecer uma vez cada com sucesso. Confira os schemas `payment`, `balance` e `settlement`. Os tópicos `payment.commands`, `balance.commands`, `settlement.commands` e `saga.results` devem ter três partições e uma réplica cada. O broker único não tolera a perda do nó. Encerre a aplicação com Ctrl+C e use `docker compose stop` para preservar os volumes.

## Monitorar o Kafka

O Compose inicia o Kafbat Kafka UI em [localhost:8081](http://localhost:8081). O painel é local, sem login e em modo somente leitura. Aguarde o cluster `boleto-local` ficar ONLINE. Para iniciar o painel e seu broker, use `docker compose up -d kafka-ui`. Para parar apenas o painel, use `docker compose stop kafka-ui`.

- Em **Topics**, selecione um tópico e abra **Messages**. A chave da mensagem é o sagaId. Acompanhe a validação em `payment.commands`, o resultado em `saga.results`, o pedido de reserva em `balance.commands`, a resposta em `saga.results` e a intenção de liquidação em `settlement.commands`.
- Em **Consumer Groups**, consulte membros e lag de `payment-command-consumer`, `saga-result-consumer`, `balance-command-consumer` e `settlement-command-consumer`. Lag zero indica que o grupo alcançou os offsets disponíveis. A conclusão do pagamento deve ser consultada pelo GET.

O painel usa o endereço interno `kafka:29092`. A aplicação no Mac continua usando `localhost:9092`. A interface permite visualizar os payloads, portanto use somente dados fictícios.

## Consulta e pagamento com sucesso

A V3 cria quatro tabelas e duas contas fictícias. Os saldos iniciais só são inseridos pela migration. Reiniciar a aplicação preserva as movimentações. Pare qualquer versão anterior da aplicação antes de iniciar esta versão. Um grupo novo lê desde o início do log retido. Pedidos antigos em balance.commands podem afetar essas contas ou resultar em ACCOUNT_NOT_FOUND.

| contaId | Disponível inicial | Reservado inicial |
|---|---:|---:|
| 12b2d3e4-1234-4567-8901-123456789012 | R$ 1.000,00 | R$ 0,00 |
| 12b2d3e4-1234-4567-8901-123456789013 | R$ 50,00 | R$ 0,00 |

Com a aplicação em execução, use o vetor bancário sintético da RFC.

```sh
curl -i http://localhost:8080/boletos/consulta \
  -H 'Content-Type: application/json' \
  -d '{"codigo":"00191234546789012345767890123457916660000030000"}'
```

A resposta 200 contém o código de barras de 44 dígitos, Empresa Simulada, R$ 300,00 e vencimento em 20/12/2026. Envie o código como texto para preservar zeros iniciais. Formato inválido retorna 400. DV ou regra inválida retorna 422. Ambos usam application/problem+json.

Boleto.normalize mantém os DVs da representação original. Boleto.validate verifica os campos ou blocos, recompõe o código, confere o DV geral e devolve dados imutáveis. O vencimento bancário assume o ciclo de 22/02/2025. Referências e valores bancários abertos simulam R$ 100,00. A consulta não confirma registro ou possibilidade de pagamento real.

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

Para o boleto válido da primeira solicitação, aguarde `CONCLUIDO` com step 4 concluído e R$ 700 disponíveis. Para testar saldo insuficiente use a conta terminada em 013 com outra chave. O resultado é `REJEITADO` com `INSUFFICIENT_BALANCE`, sem liquidação.

## Cenário A — Falha definitiva

```sh
curl -i http://localhost:8080/pagamentos \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"81880000003000012341234567890123456789012345"}'
```

Consulte o GET com o novo sagaId até `COMPENSADO`. Confira step 3 em falha, step 5 com sucesso, motivo `SETTLEMENT_FAILED`, uma liberação e nenhum ConfirmBalance. A conta volta a R$ 700 disponíveis.

## Cenário B — Resposta atrasada

```sh
curl -i http://localhost:8080/pagamentos \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"81610000003000012341234567890123456789012345"}'
```

O Settlement grava SETTLED e posterga a primeira publicação de PaymentSettled em 30 s (SETTLEMENT_RESPONSE_DELAY_MS=30000). A consulta e os demais eventos continuam fluindo. No Kafka UI, filtre pela chave sagaId. Em settlement.commands deve haver SettlePayment seguido de QuerySettlement. Em saga.results procure SettlementStatusReported, BalanceConfirmed e depois a resposta original tardia. O GET pode passar rapidamente pela pendência. Confira também o histórico SQL abaixo.

O scheduler de Payment verifica a cada segundo o prazo de 10 s contado da intenção de liquidação. Ao vencer, mantém LIQUIDACAO_ENVIADA e a reserva, registra SETTLEMENT_OUTCOME_UNKNOWN e envia a consulta via Outbox. A decisão, o contador e o prazo usam a mesma transação e a versão da Saga. Na reinicialização, prazos vencidos continuam elegíveis.

Há até três consultas com prazo de 5 s cada e intervalos de 1 s e 2 s antes das repetições. Uma consulta PENDING ou SUSPENDED não é duplicada. PROCESSING e NOT_FOUND mantêm a espera. Após o limite, o GET indica recoveryRequired=true e o step 3 registra RECONCILIATION_RETRY_EXHAUSTED. A resposta conclusiva tardia ainda pode resolver a pendência. Timeout nunca gera outra liquidação nem libera saldo.

Os limites locais são payment.settlement-timeout-ms, payment.query-timeout-ms e payment.reconciliation-poll-ms. Para seguir a operação nos logs, use sagaId e correlationId. Os eventos incluem SETTLEMENT_TIMEOUT, RECONCILIATION_REQUESTED, QUERY_TIMEOUT, RECONCILIATION_PENDING, RECONCILIATION_RETRY_EXHAUSTED, RECONCILIATION_RESOLVED e LATE_SETTLEMENT_RESULT.

Aguarde `CONCLUIDO`. Após a resposta tardia, confirme uma liquidação, um ConfirmBalance, nenhum ReleaseBalance e R$ 400 disponíveis.

## Cenário D — Mesma chave em paralelo

No terminal 2, dispare duas requisições com a mesma chave nova. Os arquivos temporários separam as respostas.

```sh
KEY=$(uuidgen)
DIR=$(mktemp -d)
for n in 1 2; do
  curl -sS -i http://localhost:8080/pagamentos \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" \
    -d '{"contaId":"12b2d3e4-1234-4567-8901-123456789012","codigo":"00191234546789012345767890123457916660000030000"}' > "$DIR/$n" &
done
wait
cat "$DIR/1" "$DIR/2"
```

Confira um 202 e um 200 com o mesmo sagaId. O GET deve chegar a CONCLUIDO. Na sequência sucesso → A → B → D, restam R$ 100 disponíveis e zero reservado. O teste `concurrentPostCreatesOnlyOneSagaAndPublishesOneReservation` sincroniza as requisições e verifica a unicidade no banco.

## Evidências no PostgreSQL

Abra o psql e substitua `<UUID>` pelo sagaId consultado. Saia com `\q`.

```sh
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

```sql
SELECT attempts, status, failure_reason, reconciliation_required, recovery_required,
       deadline_at, next_attempt_at
FROM payment.saga_steps WHERE saga_id = '<UUID>' AND step_number = 3;

SELECT event_type, count(*) FROM payment.outbox_events
WHERE saga_id = '<UUID>' GROUP BY event_type;
```

```sql
SELECT s.id, s.status, s.version, p.amount
FROM payment.saga_instances s JOIN payment.payments p ON p.id=s.payment_id
WHERE s.id='<UUID>';

SELECT 'payment' AS inbox, count(*) FROM payment.processed_messages WHERE saga_id='<UUID>'
UNION ALL SELECT 'balance', count(*) FROM balance.processed_messages WHERE saga_id='<UUID>'
UNION ALL SELECT 'settlement', count(*) FROM settlement.processed_messages WHERE saga_id='<UUID>';

SELECT id, category, step_number, previous_status, new_status, event_type, reason
FROM payment.saga_transitions WHERE saga_id = '<UUID>' ORDER BY id;

SELECT event_type, topic, status, attempts, last_error
FROM payment.outbox_events WHERE saga_id = '<UUID>' ORDER BY created_at;
```

```sql
SELECT id, available_balance, reserved_balance FROM balance.accounts
WHERE id IN ('12b2d3e4-1234-4567-8901-123456789012', '12b2d3e4-1234-4567-8901-123456789013');
SELECT id, amount, status FROM balance.reservations WHERE saga_id = '<UUID>';
SELECT message_type, outcome, reason FROM balance.processed_messages WHERE saga_id = '<UUID>';
SELECT event_type, status, attempts FROM balance.outbox_events WHERE saga_id = '<UUID>';
```

```sql
SELECT id, status, amount, failure_reason, settled_at
FROM settlement.settlements WHERE saga_id = '<UUID>';
SELECT event_type, status, attempts FROM settlement.outbox_events
WHERE saga_id = '<UUID>' ORDER BY created_at;
```

## Garantias e recuperação local

A V2 cria seis tabelas em payment. O PostgreSQL arbitra a chave global com UNIQUE e ON CONFLICT. O hash preserva os DVs e a representação original. O GET lê um único snapshot. A transição exige versão, estado e step esperados. Um conflito desfaz a transação inteira, incluindo a Inbox, antes da reavaliação.

O publisher local verifica pendências a cada 200 ms (payment.poll-ms), envia o envelope v1 com chave sagaId e aguarda o ACK fora da transação SQL. Reenvios mantêm messageId. A validação usa payment-command-consumer e o orquestrador usa saga-result-consumer. O consumidor confirma cada registro após commit. Duplicatas são esperadas. Os resultados de validação são conferidos contra o evento durável do próprio Payment.

Cada ciclo de publicação tem até três tentativas com espera de 1 e 2 segundos. SUSPENDED preserva o evento e sinaliza recuperação no step ainda aberto. O consumidor interrompe o container afetado diante de mensagem inválida ou esgotamento das tentativas técnicas. Não há DLQ automática. O 006 automatiza apenas a reconciliação de liquidação.

O grupo balance-command-consumer processa cada comando em transação local com Inbox, lock de conta, efeito e Outbox. O publisher compartilhado envia o resultado após commit, sem segurar o lock. A Inbox preserva a primeira decisão de reserva inclusive em rejeições. Um novo messageId equivalente recebe uma nova resposta com a mesma decisão. Uma repetição do mesmo messageId não cria outra resposta. Divergências ficam registradas como CONFLICT na Inbox, sem evento de rejeição. Falha técnica desfaz a transação.

ConfirmBalance reduz apenas o reservado. ReleaseBalance devolve o reservado ao disponível. A reserva só pode sair de RESERVED uma vez. Balance confia nos comandos internos do orquestrador. Payment dispara confirmação ou liberação somente após um resultado conclusivo de Settlement.

Uma única transação grava Inbox, decisão e Outbox. Apenas o vencedor do INSERT por saga_id executa o simulador. Redelivery do mesmo messageId não cria resposta adicional. Um novo ID para a mesma operação recupera o resultado persistido, inclusive o instante original. Mudar valor ou barcode para a mesma Saga registra CONFLICT sem nova movimentação.

QuerySettlement usa o sagaId do envelope e payload vazio. A resposta SettlementStatusReported informa o estado salvo mesmo com a publicação original pendente. NOT_FOUND não cria registro. PROCESSING e NOT_FOUND mantêm a Saga pendente sem liberar saldo. Payment só aceita um resultado de consulta vinculado a um comando próprio. O 006 agenda a consulta em caso de timeout no step 3. O simulador local normalmente conclui na mesma transação. PROCESSING foi testado com um registro controlado.

Payment usa o sagaId como correlationId inicial. Acompanhe os dois campos nos logs. Para envelopes inválidos, use tópico, partição e offset. A entrega é pelo menos uma vez. Uma queda após ACK e antes de PUBLISHED pode repetir o envio. A Inbox e as guardas de domínio protegem os efeitos financeiros.

Após corrigir uma indisponibilidade, preserve os dois volumes, reinicie a infraestrutura e a aplicação com as mesmas configurações. Confira o GET, as transições e os eventos pendentes. Prazos elegíveis são retomados. Para eventos SUSPENDED ou mensagens inválidas persistentes, investigue o motivo antes de tentar novamente. Reiniciar não reativa eventos suspensos. Não edite saldos ou estados terminais para forçar a conclusão.

## Limitações e evoluções futuras

A automação cobre apenas o step 3. A reexecução de comandos lógicos dos steps 1, 2, 4 e 5 da RFC §10 foi adiada. Após uma falha de comunicação, esses steps podem permanecer pendentes, inclusive em LIQUIDADO ou COMPENSANDO. Continuam os retries de transporte existentes. Não há reativação automática de Outbox suspenso, scripts administrativos ou recuperação genérica. A queda entre ACK e gravação de PUBLISHED e a indisponibilidade total do broker não foram injetadas neste incremento.

O ambiente local pressupõe uma instância, broker único e tópicos internos confiáveis. Os prazos dependem do polling e da disponibilidade de banco e broker. A simulação de B atrasa a entrega original. Não há integração bancária real.

Como evolução, avaliar recuperação controlada por etapa e testes de queda de processo após ACK, indisponibilidade prolongada e reinício com confirmação ou liberação pendente.
