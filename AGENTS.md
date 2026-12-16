# AGENTS.md — Case técnico: pagamento assíncrono de boletos

## 1. Missão e escopo

Implemente o back-end do case técnico do Itaú, conforme a baseline RFC-001 v1.1. O objetivo é entregar uma aplicação local, funcional, simples, testável e defensável tecnicamente, com Saga orquestrada, consistência, mensageria e tratamento de falhas.

**Simplicity First.** Priorize os requisitos obrigatórios e os cenários A–D. Não simule uma infraestrutura bancária de produção. Saldo, beneficiário e liquidação são fictícios: jamais utilize dados financeiros reais, credenciais reais ou integrações bancárias externas.

O responsável pelas decisões técnicas é o mantenedor (Eric). O agente implementa, testa e explica; não muda unilateralmente o escopo, as garantias ou os contratos.

## 2. Fontes de verdade e regras de mudança

Antes de implementar um incremento, leia as seções pertinentes de:

- `docs/RFC.md` — RFC-001 v1.1, RF/RNF, invariantes, ADRs, fases e testes.
- `docs/contracts/openapi.yaml` — OpenAPI 3.0.3, versão 1.1.0.
- `docs/contracts/asyncapi.yaml` — AsyncAPI 3.0.0, versão 1.1.0; messageVersion=1.
- `docs/specs/<incremento>/spec.md` e `plan.md`, se existentes.
- Enunciado original, ADRs e diagramas disponíveis em `docs/`.

O enunciado define os requisitos; RFC/ADRs definem as decisões; os YAMLs definem as interfaces. Diagramas são apoio visual, não autorização para contrariar a baseline. Se algum arquivo ainda não estiver no caminho indicado, procurar no repositório e apontar a ausência antes de assumir seu conteúdo.

Em caso de divergência ou ambiguidade que afete o contrato, o domínio ou as garantias financeiras, informar a inconsistência, propor a menor solução e aguardar aprovação. Não alterar YAMLs, estados, tópicos, constraints ou decisões aprovadas de forma silenciosa. Escolhas locais de implementação reversíveis, que respeitem o RFC, podem ser feitas e justificadas no resumo do incremento.

## 3. Stack e arquitetura

- Java 21 (LTS), Spring Boot, Maven, Spring Data JPA, Flyway, PostgreSQL e Spring Kafka.
- JUnit 5, Mockito quando adequado; testes de integração com infraestrutura real (Testcontainers se viável). Docker Compose para dependências locais.
- Escolher e fixar versões compatíveis no incremento de fundação; não trocar versões principais ou adicionar dependências relevantes sem justificativa/aprovação.
- Um monólito modular e um processo de aplicação. Um PostgreSQL com schemas `payment`, `balance`, `settlement`. Kafka real, com quatro tópicos descritos no AsyncAPI.
- Package by Feature: `boleto`, `payment`, `balance`, `settlement` e infraestrutura compartilhada mínima. Dentro de cada módulo, separar responsabilidades de domínio, casos de uso e adapters quando isso melhorar legibilidade/testabilidade; não criar camadas vazias, interfaces sem necessidade ou um framework próprio.
- Payment contém APIs, idempotência e orquestrador; Boleto contém regras puras de validação; Balance administra contas/reservas; Settlement administra liquidações/consultas.
- Cada módulo possui seus repositórios/tabelas e commits locais. Não acessar repositórios internos de outro módulo, fazer joins/FKs entre schemas ou envolver toda a Saga em uma única transação. Usar UUIDs como referências lógicas entre participantes.
- Participantes financeiros comunicam-se por Kafka; o orquestrador decide o fluxo. A validação pura de Boleto pode ser invocada internamente.
- Não implementar a V2 (microserviços extraídos, infraestrutura AWS, DLQ automática, Circuit Breaker, tracing distribuído, Schema Registry, coordenação de múltiplas instâncias). Não adicionar Redis, Spring Modulith, Temporal, Camunda ou outras plataformas sem aprovação.

Estrutura proposta inicial (adaptar ao repositório existente sem renomear arquivos desnecessariamente):

```text
AGENTS.md
README.md
pom.xml
docker-compose.yml
docs/
  RFC.md
  contracts/
    openapi.yaml
    asyncapi.yaml
  specs/
src/main/java/<base-package>/
  boleto/
  payment/
  balance/
  settlement/
  infrastructure/messaging/
src/main/resources/db/migration/
src/test/java/<base-package>/
```

## 4. Invariantes que nunca podem ser quebradas

### 4.1. Boleto e contrato REST

- Respeitar as três rotas e os status HTTP do OpenAPI. Consulta síncrona não cria Saga. Nova solicitação retorna 202 somente depois do commit, sem aguardar pagamento. GET lê o estado persistido.
- Preservar a sequência original normalizada (44/47/48 dígitos) em `normalized_code`, removendo apenas espaços, pontos e hífens; não descartar DVs da linha antes de verificá-los.
- Rejeitar formato inválido em HTTP 400. Na consulta, regra/DV inválido retorna 422. Na criação, regra de negócio é validada pela Saga.
- `ValidatePayment.code` contém 44/47/48 dígitos; `PaymentValidated` fornece `barcode` canônico de 44 e `amount`. Aplicar Módulo 10/11 específicos da representação, incluindo as exceções diferentes do M11 bancário e de arrecadação. Usar vetores sintéticos do RFC §4.1.
- Aplicar a política determinística de valor, beneficiário, vencimento e `origemDados` do RFC. Nunca aceitar o valor financeiro informado pelo cliente no POST de pagamento.
- Valores monetários com BigDecimal e NUMERIC(19,2); não usar float/double. Usar UUID para identidade, UTC para timestamps; data de vencimento como LocalDate.

### 4.2. Idempotência e concorrência

- Mesma Idempotency-Key + mesmo hash = mesma Saga e resposta idempotente 200; chave igual com hash diferente = 409. Nova chave = outra operação lógica.
- Hash SHA-256 da representação UTF-8 `uuidContaEmMinusculas + ":" + normalized_code`. Representações distintas de 44/47/48 dígitos não são equivalentes; separadores equivalentes não alteram o hash.
- Constraint UNIQUE em idempotency_key e criação atômica de pagamento/Saga/step/Outbox. Usar insert-on-conflict ou equivalente seguro; não implementar check-then-insert desprotegido, lock JVM ou cache como garantia.
- Balance: bloquear a conta no PostgreSQL (lock pessimista), transação curta, verificar disponibilidade sob lock e garantir saldo não negativo. Uma reserva lógica por saga_id, com constraint e guardas de transição.
- Reserva diminui disponível e aumenta reservado; confirmação reduz reservado; liberação devolve disponível e reduz reservado. Nunca confirmar/liberar duas vezes ou reverter reserva terminal.
- Settlement: uma liquidação lógica por saga_id; estado/resultado persistido; impedir nova liquidação em redelivery ou comando equivalente. Não confundir exatamente um efeito lógico com entrega exactly-once.
- Payment: controle de versão da Saga e transições condicionadas ao estado/step esperado. Resultados tardios, repetidos ou conflitantes não reabrem estados terminais nem duplicam ações. Tratar conflito de versão com rollback e reavaliação.

### 4.3. Saga

- Respeitar nomes, steps e transições do RFC e OpenAPI; não inventar novos estados globais.
- RECEBIDO → VALIDADO → SALDO_RESERVADO (marco histórico) → LIQUIDACAO_ENVIADA → LIQUIDADO → CONCLUIDO.
- Validação rejeitada ou reserva rejeitada antes de obter saldo: REJEITADO. Falha definitiva de liquidação: COMPENSANDO → COMPENSADO, somente após BalanceReleased.
- Persistir SALDO_RESERVADO no histórico e LIQUIDACAO_ENVIADA + step 3 + comando SettlePayment no mesmo commit. LIQUIDACAO_ENVIADA indica intenção durável, não ACK nem liquidação. Nunca regredir estado em callback do publisher.
- LIQUIDADO exige resultado confiável de liquidação; CONCLUIDO exige também confirmação de saldo. Persistir reservation_id/settlement_id na Saga quando conhecidos.
- Steps: VALIDAR(1), RESERVAR(2), LIQUIDAR(3), CONFIRMAR(4), LIBERAR(5). LIBERAR é alternativa compensatória; criar somente steps pertinentes. Preservar sucesso histórico da reserva mesmo após liberar.
- Steps PENDENTE/EXECUTANDO/SUCESSO/FALHA: timeout ou ausência de resultado não é FALHA definitiva. Persistir estado, steps, transições, motivo e pendências. Transições e Outbox seguinte são atômicos no módulo Payment.

### 4.4. Kafka, Inbox e Outbox

- Tópicos: payment.commands, balance.commands, settlement.commands, saga.results. Preservar nomes, envelopes, mensagens, payloads e grupos do AsyncAPI.
- Key=sagaId; ordenação apenas dentro do mesmo tópico/partição. Configuração local: 3 partições, RF=1, acks=all, produtor idempotente, auto-commit desabilitado. Não prometer HA ou exactly-once ponta a ponta.
- Cada schema mantém processed_messages (Inbox) e outbox_events. Em uma transação local: deduplicar messageId, aplicar efeito/estado, gravar resposta ou próximo comando no Outbox. Confirmar offset somente depois do commit. Não confirmar registros anteriores ainda não processados.
- Reenvio da mesma linha Outbox conserva messageId e envelope. Publisher marca PUBLISHED somente após ACK do broker. Duplicidade após ACK sem marcação é esperada; a Inbox e as invariantes absorvem.
- Comando lógico equivalente com novo messageId conserva sagaId e identidades de negócio; recuperar/emitir resposta correspondente sem reaplicar efeito. Propagar causationId/correlationId corretamente.
- Um publisher local, polling simples. Não fazer I/O de Kafka mantendo locks financeiros abertos. Não publicar diretamente em substituição ao Outbox.

### 4.5. Resiliência e recuperação

- Seguir RFC §§9–10. Separar tentativas do publisher, consumidor e comandos lógicos; cada ciclo tem até 3 tentativas com backoff 1s/2s. Configurar deadlines/timeouts locais conforme RFC; não criar retries infinitos ou multiplicados inadvertidamente.
- Publisher esgotado: Outbox SUSPENDED, last_error sanitizado, sem descartar. Consumer esgotado: não confirmar offset; parar consumo afetado e diagnosticar, sem DLQ/skip automático. A limitação de disponibilidade é explícita.
- Timeout de liquidação não é falha de negócio. Manter LIQUIDACAO_ENVIADA, reserva e step 3; emitir QuerySettlement por sagaId. SETTLED → confirmar; FAILED definitivo → liberar; PROCESSING/NOT_FOUND → pendente. Não repetir SettlePayment cegamente nem compensar por timeout.
- Separar retry de transporte (mesmo envelope) de reexecução de comando lógico (identidade de negócio estável, novo messageId). Se Outbox anterior ainda PENDING/SUSPENDED, evitar gerar novo comando equivalente; respeitar a exceção de consulta de liquidação do RFC.
- Para confirmação/liberação tecnicamente pendentes, conservar LIQUIDADO/COMPENSANDO e a reserva; reprocessar de forma segura. Após esgotar etapa, marcar recovery_required, exibir recoveryRequired no GET; não tornar terminal.
- Retomar registros elegíveis após restart. Scheduler simples verifica deadlines, com guarda de versão. Documentar recuperação local controlada conforme RFC §10.3: reativar apenas Outbox/step selecionado preservando identidades, com aplicação parada e causa corrigida; nunca mudar saldo, resultado de liquidação ou estado terminal via script.

## 5. Workflow — Spec-Driven Development

1. Identifique o incremento autorizado e leia spec/plan se existirem, além dos trechos do RFC/contratos. Examine código, testes e mudanças existentes; preserve trabalho do mantenedor.
2. Se a spec/plan do incremento ainda não existir, proponha uma spec curta (requisitos, escopo, não escopo e critérios verificáveis) e um plano pequeno (arquivos, dependências, implementação e testes). Peça aprovação do plano antes de começar uma nova frente; não impeça correções triviais dentro do escopo já aprovado.
3. Implemente somente o incremento aprovado; evite refatorações não relacionadas. Adicione migrations incrementais e testes junto dos efeitos de negócio. Aplique Inbox/Outbox no mesmo incremento que usa mensageria.
4. Execute os testes e verificações reais disponíveis para o incremento. Corrija falhas relacionadas; não enfraqueça testes, ignore asserts, oculte erros ou alegue sucesso sem executar. Se infraestrutura/dep estiver indisponível, informe o comando, erro e o que não foi verificado.
5. Revise o diff: contratos, invariantes, transações, SQL, erros, logs, testes e riscos. Atualize README/spec/checklist somente quando refletir o comportamento efetivamente comprovado.
6. Entregue um resumo curto em português: mudanças e por quê, arquivos relevantes, comandos/testes/resultado, limitações e próxima etapa. Não iniciar outra frente, criar commit, fazer push ou deploy sem pedido expresso.

Sequência: 001 fundação (Maven/Java, Docker Compose, Flyway, schemas, Kafka) → 002 Boleto → 003 Payment/Saga → 004 Balance → 005 Settlement e integração → 006 falhas/recuperação → 007 entrega. Adaptar nomes de specs ao repositório; evitar preparar todas de uma vez.

## 6. Qualidade, testes e segurança

- Estilo: código Java legível, nomes consistentes (preferir inglês no código, respeitar enums/contratos existentes), responsabilidades pequenas, injeção por construtor e dependências explícitas. Evitar abstrações, DTOs e mapeamentos em excesso; não expor entidades JPA diretamente no contrato REST.
- Transações nas fronteiras de casos de uso/consumidores; não confiar em @Transactional sozinho para concorrência. Usar constraints/migrations, não ddl-auto update; testar migrations em PostgreSQL. Usar Spring Data JPA/JDBC de modo pragmático (SQL explícito quando garantir atomicidade).
- Configuração externalizada; secrets apenas fictícios ou variáveis locais. Nunca gravar credenciais reais no código, git ou logs. Não executar comandos destrutivos (inclusive limpeza de volumes) sem autorização quando afetarem os dados do usuário.
- Logs estruturados por sagaId, correlationId, messageId, step, transition, attempt e reason code; não logar código de barras, conta, chave de idempotência ou payload financeiro completo.
- Testes unitários para algoritmos e estados; testes reais de integração para constraint, concorrência, transactions, Kafka, Inbox/Outbox, ACK e restart. Não substituir garantias de banco/broker por mocks. Usar clock/await com deadline em vez de sleeps arbitrários.
- Evidências mínimas: happy path e T01–T17 pertinentes do RFC, sobretudo A (falha definitiva, saldo liberado uma vez), B (liquidação ocorreu, resposta perdida, consulta antes de decisão), C (redelivery sem efeitos repetidos) e D (mesma chave em requests concorrentes, uma Saga). Cobrir também disputa de saldo entre Chaves distintas e conflito 409.
- Validar OpenAPI/AsyncAPI com ferramenta adequada quando disponível; checar compatibilidade com JSON/Java. O RFC registra verificações locais de schema, não execução real da aplicação.
- Comandos de referência quando configurados: `./mvnw test`, `./mvnw verify`, `docker compose config` e `docker compose up -d`. Se não houver wrapper, usar `mvn`. Não declarar comandos existentes até verificar.
- README final: pré-requisitos, build, execução, seed fictício, exemplos curl, como executar testes e reproduzir A–D, recuperação local e limitações. Não provisionar recursos pagos nem criar front-end.

## 7. Definition of Done por incremento

- [ ] Escopo e critérios de aceitação aprovados, preservando a baseline.
- [ ] Build e testes aplicáveis executados, com resultados relatados honestamente.
- [ ] Contratos, transições e garantias de domínio preservados.
- [ ] Sem dependências ou componentes desnecessários; mudanças focadas.
- [ ] Falhas e limitações explícitas; não confundir simulação com integração real.
- [ ] Diff revisado, documentação mínima atualizada e explicação suficiente para o mantenedor defender a implementação.

**Princípio final:** o objetivo não é maximizar linhas de código. É entregar o menor back-end executável que demonstre, com evidências, as garantias exigidas pelo case e que o mantenedor consiga explicar.
