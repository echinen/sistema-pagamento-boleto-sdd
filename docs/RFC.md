# RFC-001 — Pagamento assíncrono de boletos com Saga orquestrada

| Informação | Valor |
|---|---|
| Autor | Eric Mikio Chinen |
| Versão | 1.1 — baseline alinhada para implementação |
| Data | 16/12/2026 |
| Status | Baseline de implementação; decisões de arquitetura e contratos alinhados; execução/testes pendentes |
| Escopo | Case técnico back-end Itaú — Boletos + Saga |
| Princípio | Simplicity First: entregar o núcleo funcional antes de adicionar complexidade |

## 1. Contexto e objetivo

Construir uma aplicação back-end para consultar informações de boletos, receber solicitações de pagamento e acompanhar seu processamento assíncrono. A solução deve demonstrar consistência transacional, idempotência, concorrência, mensageria, resiliência, persistência de estado e testes, inclusive quando o resultado da liquidação for incerto.

O problema central é **preservar a correção da operação financeira quando diferentes etapas podem falhar ou mensagens podem ser repetidas**, não reproduzir toda a infraestrutura de um banco. A decisão é implementar uma Saga orquestrada, com participantes logicamente isolados, em um monólito modular executável localmente. O caso de uso simula saldo e liquidação; não efetua movimentações financeiras reais.

**Critério de sucesso:** demonstrar o happy path e os quatro cenários de falha do desafio, explicando as garantias e limitações de cada escolha.

### 1.1. Documentos de referência

- `case-tech-backend(1).pdf`: enunciado original e critérios de avaliação.
- `openapi.yaml` (OpenAPI 3.0.3, versão 1.1.0): contrato REST alinhado.
- `asyncapi.yaml` (AsyncAPI 3.0.0, versão 1.1.0): contrato de mensageria alinhado.
- Desenhos Excalidraw: arquitetura, estado da Saga, happy/unhappy paths e modelagem dos schemas.

Este RFC explica **o quê, por quê e como**. Os contratos são a referência para os detalhes de interface; os ADRs registram o racional das decisões. Instruções executáveis ficarão no README. As decisões de alinhamento estão no §14. Os contratos foram revisados junto desta versão; a alteração de payload ocorre antes de existir qualquer aplicação/cliente publicado. O envelope Kafka mantém messageVersion=1.

## 2. Escopo e requisitos

### 2.1. Requisitos funcionais (V1)

| ID | Requisito | Comportamento esperado |
|---|---|---|
| RF01 | Normalização | Aceitar 44 dígitos ou linha digitável de 47/48 dígitos; remover somente os separadores permitidos e rejeitar entradas inválidas. |
| RF02 | Validação | Verificar os DVs de acordo com o tipo e a representação do boleto; aplicar Módulo 10/11 conforme as regras correspondentes. |
| RF03 | Consulta | Retornar beneficiário, valor, vencimento e origem de cada dado (extraído, simulado ou indisponível). |
| RF04 | Solicitação | Receber confirmação de pagamento com `Idempotency-Key`, registrar a operação e devolver `sagaId` sem esperar a liquidação. |
| RF05 | Acompanhamento | Consultar estado, etapa atual, steps executados, motivo de falha/pendência e indicador de recuperação manual. |
| RF06 | Saga | Orquestrar validação, reserva, liquidação, confirmação de saldo e compensação caso a liquidação falhe definitivamente. |

### 2.2. Requisitos não funcionais (V1)

| ID | Requisito | Mecanismo escolhido |
|---|---|---|
| RNF01 | Idempotência | Chave + hash de payload na API; Inbox + invariantes de domínio nos consumidores. |
| RNF02 | Concorrência | Constraint única e transação na criação; lock de conta; controle de versão da Saga. |
| RNF03 | Mensageria | Kafka real, processamento assíncrono, redelivery, confirmação após commit local. |
| RNF04 | Resiliência | Timeouts persistidos, retry limitado/backoff, distinção entre falha definitiva e resultado desconhecido, reconciliação segura. |
| RNF05 | Persistência | Estado, steps e transições no PostgreSQL, volumes persistentes. |
| RNF06 | Testes | Validação, transições, compensação, duplicidades, concorrência e timeout. |
| RNF07 | Observabilidade | Logs estruturados com `sagaId` e `correlationId`, sem dados sensíveis. |

### 2.3. Recorte de entrega

**V1 — implementar:** APIs, validação dos boletos, máquina de estados, simuladores persistidos, Kafka, PostgreSQL, Inbox/Outbox, concorrência, retry/timeout, consulta/reconciliação mínima, testes e execução local reproduzível. Inbox/Outbox é diferencial escolhido para fechar a garantia entre o banco e a mensageria; não é requisito de implementação explícito do enunciado.

**V2 — apenas propor:** serviços extraídos de forma independente, AWS, DLQ com governança de reprocessamento, Circuit Breaker, automação ampliada de recuperação e reconciliação, tracing e alarmes. Testcontainers é diferencial útil, se couber na V1 sem atrasar os testes obrigatórios.

**Fora do escopo:** front-end, integrações bancárias reais, autenticação corporativa, deploy em nuvem, dados reais, alta disponibilidade de produção, integração com sistemas de compensação reais e benchmarks de escala. O enunciado não define SLOs nem volume de transações; não serão inventados.

## 3. Arquitetura proposta — V1

### 3.1. Componentes e limites

Um processo Java/Spring Boot, um broker Kafka local e uma instância PostgreSQL, com três schemas. Cada módulo controla sua lógica de negócio. A comunicação entre os participantes da Saga ocorre por Kafka e os commits são locais, independentes entre as etapas. Não há uma única transação de banco abrangendo toda a Saga.

```mermaid
flowchart LR
  C[Cliente HTTP] --> P
  subgraph App[Aplicação Spring Boot — monólito modular]
    P[Payment API + Saga Orchestrator]
    B[Boleto: normalização e validação]
    A[Balance: reserva, confirmação e liberação]
    S[Settlement: liquidação e consulta simulada]
    P -->|chamada interna pura| B
  end
  P <-->|comandos e resultados| K[(Kafka)]
  A <-->|comandos e resultados| K
  S <-->|comandos e resultados| K
  subgraph DB[Instância PostgreSQL]
    DP[(payment)]
    DA[(balance)]
    DS[(settlement)]
  end
  P --> DP
  A --> DA
  S --> DS
```

| Módulo | Responsabilidades | Persistência |
|---|---|---|
| Payment | APIs, idempotência HTTP, registro da operação, máquina de estados e coordenação dos comandos. Consumidor dos resultados e de `ValidatePayment`. | `payment` |
| Boleto | Normalização, validação de DVs, classificação e obtenção de dados simulados. Regras puras reutilizadas na consulta e validação da Saga. | Sem schema próprio |
| Balance | Conta simulada, disponibilidade, reserva, confirmação e liberação. Não decide a próxima etapa da Saga. | `balance` |
| Settlement | Simular liquidação e manter seu resultado consultável, inclusive se a resposta original for perdida. | `settlement` |
| Infraestrutura de mensageria | Serialização, consumidores, publicação do Outbox, logs e configuração. Não contém política de negócio. | Tabelas técnicas pertencentes a cada módulo |

### 3.2. Regras de arquitetura

- Um único artefato executável; módulos por domínio e responsabilidades claras. Separar domínio/aplicação/adapters onde isso ajudar a testar; não criar camadas vazias.
- Nada de acessar repositórios, tabelas ou entidades internas de outro módulo. Referências entre módulos são identificadores lógicos, sem joins ou FKs cruzando schemas.
- O orquestrador emite comandos e decide o fluxo em função dos resultados; os participantes não avançam a Saga autonomamente.
- A validação pura pode ser feita por chamada interna ao módulo Boleto. Já as etapas que simulam participantes independentes atravessam o Kafka, com transações locais e resultados persistidos.
- Não usar lock em memória como garantia financeira; a proteção deve funcionar no banco. Estado de negócio não pode depender da memória do processo.
- O monólito não reproduz isolamento de falhas de processo ou rede de microserviços; falhas são exercitadas de maneira controlada, usando broker e transações reais. Também não permite escalar os módulos independentemente.

### 3.3. Stack proposta

| Item | Escolha |
|---|---|
| Linguagem/framework | Java 21 e Spring Boot (versões exatas a fixar no build) |
| Build | Maven |
| Banco | PostgreSQL, migrations Flyway |
| Mensageria | Apache Kafka, Spring Kafka, JSON |
| Ambiente local | Docker Compose, com volumes nomeados |
| Testes | JUnit, Mockito quando apropriado, integração com banco e Kafka reais |
| Documentação | RFC + ADRs + OpenAPI + AsyncAPI + Excalidraw + README |

A versão do Java e as bibliotecas auxiliares são propostas operacionais, não exigências do case. Evitar frameworks adicionais de workflow, caches e orquestradores externos enquanto não necessários.

## 4. Contrato REST

O detalhe de campos, códigos e exemplos reside no OpenAPI.

| Método e rota | Entrada | Resposta e semântica |
|---|---|---|
| `POST /boletos/consulta` | `codigo` | `200`: dados consultados; `400`: formato inválido; `422`: DV/regra de negócio inválida. Não cria Saga. |
| `POST /pagamentos` | `Idempotency-Key`, `codigo`, `contaId` (UUID) | `202`: nova operação após commit, com `sagaId`, `status=RECEBIDO`, `createdAt` e `Location`; `200`: mesma chave e payload equivalente, mesma Saga e estado atual; `409`: chave já usada para payload divergente; `400`: requisição inválida. |
| `GET /pagamentos/{sagaId}` | UUID da Saga | `200`: status, valor (nullable enquanto não determinado), currentStep, failureReason, recoveryRequired e steps; `404`: não encontrada; `400`: UUID inválido. |

Falhas técnicas inesperadas retornam `500` sem expor dados internos. Erros REST usam `application/problem+json` e código legível por máquina. `REJEITADO`/`COMPENSADO` são resultados de negócio consultados via HTTP `200`, não erros do GET.

### 4.1. Normalização e regras da simulação — decisão V1

1. Aceitar exclusivamente caracteres ASCII 0–9 e separadores espaço, ponto e hífen; retirar apenas esses separadores. Limite bruto de 100 caracteres; após limpeza exigir 44, 47 ou 48 dígitos. Guardar a sequência original sem separadores em `normalized_code` (varchar(48), NOT NULL). Entradas fora desse formato retornam 400, sem criar Saga.
2. A consulta e a validação da Saga usam a mesma lógica pura. Na consulta, DV/regra inválida retorna 422; em POST /pagamentos, formato válido é aceito (202) e a validação de negócio ocorre de modo assíncrono, podendo resultar em REJEITADO. Não é necessário consultar antes.
3. O comando `ValidatePayment` transporta `code` (44/47/48, incluindo os DVs originais). Só depois de validar, construir o barcode de 44 posições; `PaymentValidated` devolve `barcode` e `amount`. Persistir os dois em Payment antes da reserva.
4. O hash de idempotência é SHA-256 da representação UTF-8 determinística `uuidContaEmMinusculas + ":" + normalized_code`. Uma linha formatada e a mesma sem separadores são equivalentes; 44 versus 47/48 são representações distintas, mesmo que correspondam ao mesmo boleto. A repetição com a mesma chave e representação distinta retorna 409. Essa escolha evita perder DVs e simplifica a comparação antes da validação de negócio.
5. Classificação V1: 47 dígitos = bancário, 48 = arrecadação (início 8 obrigatório); para 44, início 8 = arrecadação, demais = bancário. A V1 usa apenas cobrança bancária comum em reais (quarta posição 9) e arrecadação no layout padrão. Não validar o significado dos campos livres específicos de cada emissor.

#### Regras de DV (posições a partir de 1)

| Representação | Validação mínima |
|---|---|
| Bancário 47 | Verificar DV dos três campos: posições 10, 21 e 32; cada cálculo M10 sobre os 9, 10 e 10 dígitos imediatamente anteriores, respectivamente. Reconstruir barcode com posições 1–4, 33, 34–47, 5–9, 11–20 e 22–31 nessa ordem. Verificar também DV geral. |
| Bancário 44 | Verificar moeda 9, DV geral na posição 5, M11 bancário sobre os outros 43 dígitos. |
| Arrecadação 48 | Quatro blocos de 12 posições (11 dados + 1 DV). Terceira posição identifica M10 para 6/7 ou M11 arrecadação para 8/9. Verificar todos os DVs dos blocos antes de concatenar os 44 dados, depois verificar DV geral. |
| Arrecadação 44 | Prefixo 8, segmento na posição 2 entre 1–7 ou 9, identificador de valor na posição 3 entre 6 e 9, DV geral na posição 4, calculado sobre os outros 43 dígitos pelo mesmo módulo definido na posição 3. |

M10: pesos alternados 2 e 1 da direita, somar algarismos dos produtos e calcular (10 - soma % 10) % 10. M11: pesos cíclicos 2 a 9 da direita. Para cobrança bancária, calcular 11 - (soma % 11), usando 1 se resultado for 0, 10 ou 11 (equivalente às regras do resto da divisão no manual bancário). Para arrecadação, resto 0 ou 1 produz DV 0; resto 10 produz DV 1; nos outros casos, 11 - resto. Não compartilhar a regra de exceção dos dois M11. Rejeitar códigos com prefixos/identificadores incompatíveis, DV incorreto ou valor efetivo inválido.

#### Política determinística de dados fictícios

- Beneficiário: sempre `Empresa Simulada`; origem `SIMULADO`. Não inferir nome do beneficiário a partir de campo livre.
- Valor bancário: posições 10–19 do barcode, em centavos; positivo = `EXTRAIDO`. Zero = valor aberto; nesta simulação usar R$ 100,00 com origem `SIMULADO`.
- Valor de arrecadação: posições 5–15 em centavos somente para identificadores 6/8 (valor efetivo em reais); exige valor positivo. Identificadores 7/9 são referência, não valor monetário: usar R$ 100,00, origem `SIMULADO`. Não interpretar referência como reais.
- Vencimento bancário: fator nas posições 6–9. Para fixtures contemporâneas, assumir ciclo iniciado em 22/02/2025, fator 1000; para fator 1000–9999, data = 22/02/2025 + (fator − 1000) dias, origem `EXTRAIDO` sob a premissa do ciclo documentado. Sem fator (0000) ou fator fora desse recorte, retornar null e `NAO_DISPONIVEL`. Não tentar desambiguar boletos históricos sem contexto externo.
- Vencimento da arrecadação: null e `NAO_DISPONIVEL`, pois data no campo livre depende do emissor, não é universal. Não inventar vencimento.
- Usar BigDecimal/NUMERIC com duas casas. A mesma entrada deve retornar exatamente os mesmos dados em consulta e validação. A V1 não impõe regra de vencimento expirado nem consulta registro, beneficiário ou campos livres de banco real.
- Retornar `origemDados` no resultado de consulta, com origens de beneficiário, valor e vencimento; API de pagamento não aceita valor informado.

Referências técnicas (consultadas para a modelagem, sem reproduzir layouts privados de campo livre): [Banco Central — operação com boleto](https://www.bcb.gov.br/meubc/faqs/p/como-funciona-a-operacao-com-boleto); [Santander — manual código de barras, abril/2025](https://cms.santander.com.br/sites/WPS/documentos/arq-cobranca-barras-port-jul22/25-05-06_134319_codigo-de%20barras-santander-abril-2025-v36-ptbr.pdf); [FEBRABAN — layout de arrecadação v8, maio/2026](https://cmsarquivos.febraban.org.br/Arquivos/documentos/PDF/Layout%20-%20C%C3%B3digo%20de%20Barras%20-%20Vers%C3%A3o%208%20-%2011_05_2026.pdf); [Sicredi — manual CNAB 400, fator de vencimento](https://www.sicredi.com.br/media/produtos/manual_cnab_400_2_1.pdf). Os vetores sintéticos abaixo foram calculados para testar os algoritmos; não são boletos reais e não devem ser pagos.

| Entrada | Código de teste | Resultado esperado |
|---|---|---|
| Bancário 44 | `00199166600000300001234567890123456789012345` | Válido, R$ 300,00, vencimento 2026-12-20 |
| Bancário 47 | `00191234546789012345767890123457916660000030000` | Válido; mesmo barcode do exemplo 44 |
| Bancário 47 — DV de campo alterado | `00191234556789012345767890123457916660000030000` | Inválido mesmo quando dados de barcode são válidos |
| Arrecadação 44 — M10 | `81610000003000012341234567890123456789012345` | Válido, R$ 300,00 |
| Arrecadação 48 — M10 | `816100000032000012341236456789012345567890123456` | Válido; mesmo barcode de arrecadação M10 |
| Arrecadação 44 — M11 | `81880000003000012341234567890123456789012345` | Válido, R$ 300,00 |
| Arrecadação 48 — M11 | `818800000033000012341231456789012341567890123457` | Válido; mesmo barcode de arrecadação M11 |
| Arrecadação 48 — DV de bloco alterado | `818800000034000012341231456789012341567890123457` | Inválido mesmo quando dados de barcode são válidos |
| Arrecadação 48 — referência | `819600000038000012341231456789012341567890123457` | Válido, valor simulado R$ 100,00 |

## 5. Saga — modelo de estados

O **status global** descreve o último marco de negócio da operação; o **status do step** descreve a execução de uma etapa individual. Consulta e solicitação são ações de API, não participantes da Saga. Os steps são criados à medida que se tornam necessários. Não se cria `LIBERAR` no happy path nem `CONFIRMAR` quando se entra em compensação.

### 5.1. Estados globais

| Estado | Significado | Terminal? |
|---|---|---|
| `RECEBIDO` | Solicitação persistida, validação pendente/em execução. | Não |
| `VALIDADO` | Boleto validado e valor definido; reserva pendente/em execução. | Não |
| `SALDO_RESERVADO` | Reserva confirmada pelo módulo Balance. | Não |
| `LIQUIDACAO_ENVIADA` | Intenção de liquidação registrada no Outbox; não significa ACK do broker nem resultado do liquidador. | Não |
| `LIQUIDADO` | Liquidação confirmada; resta efetivar a reserva. | Não |
| `CONCLUIDO` | Liquidação e confirmação da reserva concluídas. | Sim |
| `REJEITADO` | Falha de negócio anterior à reserva bem-sucedida. | Sim |
| `COMPENSANDO` | Falha definitiva da liquidação; liberação da reserva em curso. | Não |
| `COMPENSADO` | Liberação confirmada; operação não liquidada. | Sim |

### 5.2. Steps

| Número | Nome REST | Ação |
|---|---|---|
| 1 | `VALIDAR` | Validar o pagamento e determinar valor. |
| 2 | `RESERVAR` | Reservar saldo. |
| 3 | `LIQUIDAR` | Liquidar boleto e, se necessário, consultar resultado. |
| 4 | `CONFIRMAR` | Efetivar a reserva após liquidação bem-sucedida. |
| 5 | `LIBERAR` | Liberar reserva, apenas no caminho compensatório. |

`PENDENTE` = criado para execução; `EXECUTANDO` = comando em processamento/aguardando resultado; `SUCESSO` = resultado positivo confirmado; `FALHA` = resultado negativo definitivo da etapa. A ausência de resposta não significa `FALHA`. Um timeout transitório conserva a etapa não terminal e registra tentativa/motivo. A reserva continua historicamente bem-sucedida mesmo se liberada posteriormente.

```mermaid
stateDiagram-v2
    [*] --> RECEBIDO
    RECEBIDO --> VALIDADO: PaymentValidated
    RECEBIDO --> REJEITADO: PaymentRejected
    VALIDADO --> SALDO_RESERVADO: BalanceReserved
    VALIDADO --> REJEITADO: BalanceRejected
    SALDO_RESERVADO --> LIQUIDACAO_ENVIADA: SettlePayment (intenção persistida)
    LIQUIDACAO_ENVIADA --> LIQUIDADO: PaymentSettled / status SETTLED
    LIQUIDACAO_ENVIADA --> LIQUIDACAO_ENVIADA: timeout / status indeterminado
    LIQUIDACAO_ENVIADA --> COMPENSANDO: SettlementFailed / status FAILED definitivo
    LIQUIDADO --> CONCLUIDO: BalanceConfirmed
    COMPENSANDO --> COMPENSADO: BalanceReleased
    LIQUIDADO --> LIQUIDADO: resultado técnico pendente
    COMPENSANDO --> COMPENSANDO: resultado técnico pendente
    CONCLUIDO --> [*]
    REJEITADO --> [*]
    COMPENSADO --> [*]
```

### 5.3. Happy path

| Ordem | Evento ou ação | Estado após processamento | Efeito/step |
|---|---|---|---|
| 0 | `POST /pagamentos` | `RECEBIDO` | Cria step 1 `PENDENTE`, grava `ValidatePayment` no Outbox. |
| 1 | `PaymentValidated` | `VALIDADO` | Step 1 `SUCESSO`; persiste barcode e valor; cria step 2 e `ReserveBalance`. |
| 2 | `BalanceReserved` | `SALDO_RESERVADO` (marco histórico) | Step 2 `SUCESSO`; persiste `reservation_id`; cria step 3. |
| 3 | Intenção de envio durável (mesmo commit da ordem 2) | `LIQUIDACAO_ENVIADA` | Step 3 `EXECUTANDO`; grava `SettlePayment` no Outbox, deadline de espera a partir da intenção. |
| 4 | `PaymentSettled` ou consulta `SETTLED` | `LIQUIDADO` | Step 3 `SUCESSO`; cria step 4 e `ConfirmBalance`. |
| 5 | `BalanceConfirmed` | `CONCLUIDO` | Step 4 `SUCESSO`; pagamento terminal. |

As mudanças de estado, histórico, criação de step e Outbox seguinte são atômicas **no módulo Payment**. `LIQUIDACAO_ENVIADA` não é prova de liquidação: o avanço para `LIQUIDADO` só ocorre com resultado positivo confirmado. Ao consumir BalanceReserved, registrar SALDO_RESERVADO no histórico, persistir reserva e criar step 3, transição LIQUIDACAO_ENVIADA e Outbox na mesma transação. O estado observável após o commit é LIQUIDACAO_ENVIADA. Não atualizar a Saga ao receber ACK do publisher; isso evita regressão se o resultado chegar rapidamente. Nos outros steps, PENDENTE é registrado na criação (step 1 na API); EXECUTANDO é registrado antes do primeiro envio, em commit local antes de Kafka, sem sobrescrever um step já concluído. O deadline mede desde a intenção durável de execução, não comprova entrega; expiração não equivale a falha.

### 5.4. Unhappy paths

| Cenário | Ação da Saga | Estado resultante |
|---|---|---|
| Boleto inválido | `PaymentRejected`; step 1 `FALHA`; não reservar. | `REJEITADO` |
| Conta inexistente/saldo insuficiente | `BalanceRejected`; step 2 `FALHA`; nenhuma reserva bem-sucedida. | `REJEITADO` |
| A — liquidação definitivamente falhou | `SettlementFailed` (ou `FAILED` definitivo na consulta); step 3 `FALHA`; cria step 5, emite `ReleaseBalance`; após `BalanceReleased`, step 5 `SUCESSO`. | `COMPENSANDO` → `COMPENSADO` |
| B — liquidação feita, resposta perdida | Registra `SETTLEMENT_OUTCOME_UNKNOWN`; mantém reserva e step 3 em execução; emite `QuerySettlement`. Se `SETTLED`, confirma saldo; se `FAILED` definitivo, compensa. | `LIQUIDACAO_ENVIADA` até evidência confiável |
| C — redelivery | Deduplicação de mensagem e invariantes do participante; não repete efeitos nem avança estado novamente. | Estado preservado |
| D — mesma chave simultânea | Constraint única + comparação de hash; uma Saga, um comando inicial e identificador único. | Mesma operação para ambos (se payload equivalente) |
| Confirmação/liberação com falha técnica | Repetir de forma idempotente ou recuperar com intervenção; não declarar conclusão/compensação antecipada. | `LIQUIDADO` ou `COMPENSANDO` |

**Regra financeira:** jamais liberar a reserva apenas porque expirou o timeout de liquidação. `PROCESSING` e `NOT_FOUND` não comprovam falha definitiva; a reserva permanece até resolução segura. Após tentativa limitada, registrar condição pendente e disponibilizar recuperação. Se surgir resultado positivo tardio, usar a mesma transição válida; ignorar resultados antigos ou conflitantes sem aplicar novos efeitos, registrando conflito para investigação.

## 6. Mensageria — contratos Kafka

### 6.1. Tópicos e responsabilidades

| Tópico | Consumidor lógico / grupo | Tipos de mensagem |
|---|---|---|
| `payment.commands` | Payment / `payment-command-consumer` | `ValidatePayment` |
| `balance.commands` | Balance / `balance-command-consumer` | `ReserveBalance`, `ConfirmBalance`, `ReleaseBalance` |
| `settlement.commands` | Settlement / `settlement-command-consumer` | `SettlePayment`, `QuerySettlement` |
| `saga.results` | Payment Orchestrator / `saga-result-consumer` | `PaymentValidated`, `PaymentRejected`, `BalanceReserved`, `BalanceRejected`, `BalanceConfirmed`, `BalanceReleased`, `PaymentSettled`, `SettlementFailed`, `SettlementStatusReported` |

Comandos expressam uma intenção; resultados expressam o resultado observado. Falha técnica transitória não deve ser mascarada como `SettlementFailed`/`BalanceRejected`, que representam decisões definitivas de negócio. O AsyncAPI detalha os payloads e direções. `QuerySettlement` usa `sagaId` do envelope para buscar o registro do participante, com payload vazio. `SettlementStatusReported` retorna `SETTLED`, `FAILED`, `PROCESSING` ou `NOT_FOUND`; apenas falha definitiva e confirmada habilita compensação.

### 6.2. Envelope e configuração

| Campo | Semântica |
|---|---|
| `messageId` | UUID identificador do evento/comando; permanece estável em reenvio do mesmo Outbox. |
| `messageType`, `messageVersion` | Tipo do comando/resultado e versão (1). |
| `sagaId` | Identidade da operação e chave Kafka. |
| `correlationId` | Correlação ponta a ponta, propagada do início ao fim. |
| `causationId` | ID da mensagem que causou a atual, nulo quando não houver. |
| `occurredAt` | Data/hora UTC do evento. |
| `payload` | Campos específicos e versionados. |

Kafka: 4 tópicos, 3 partições por tópico, replication factor 1 **local**; `acks=all`, produtor idempotente, auto-commit de offset desabilitado. RF=1 não provê tolerância à perda do broker. Usar `sagaId` como key para ordenar mensagens da mesma Saga **dentro de uma partição de um mesmo tópico**; não existe ordem global entre tópicos. Concorrência entre operações da mesma conta é protegida no banco, não pela chave Kafka.

Entrega **at-least-once**, não exactly-once ponta a ponta. Efeitos financeiros únicos são obtidos mediante transação + deduplicação + restrições de domínio. Não utilizar Schema Registry na V1.

## 7. Persistência e modelo lógico

Um PostgreSQL local, schemas separados e migrations reprodutíveis. Chaves UUID para operação/participantes; timestamps em UTC; dinheiro `NUMERIC(19,2)`; códigos como texto para preservar zeros. O modelo abaixo é lógico (não substitui migration SQL). IDs e colunas auxiliares ainda podem ser ajustados na implementação, preservando as invariantes.

### 7.1. Schema `payment`

| Tabela | Campos principais e constraints |
|---|---|
| `payments` | `id` PK; `account_id` NOT NULL; `normalized_code` varchar(48) NOT NULL (44/47/48 dígitos); `barcode` varchar(44) nullable até validação; `amount` nullable até validação e positivo quando preenchido; `idempotency_key` UNIQUE NOT NULL; `request_hash` varchar(64) NOT NULL; `created_at`. |
| `saga_instances` | `id` PK (sagaId); `payment_id` FK UNIQUE; `status`, `current_step`, `failure_reason`, `reservation_id` e `settlement_id` UUID nullable (referências lógicas); `version` (lock otimista), `created_at`, `updated_at`. |
| `saga_steps` | `id` PK; `saga_id` FK; `step_number` UNIQUE em conjunto com saga; `step_name`, `status`, `attempts`, `failure_reason`, `created_at`, `started_at`, `finished_at`; `deadline_at`, `next_attempt_at`, `reconciliation_required`, `recovery_required` (boolean NOT NULL default false). `attempts` conta comandos lógicos por ciclo; para step 3, conta consultas de reconciliação (não envio da liquidação). |
| `saga_transitions` | `id` PK crescente; `saga_id` FK; `step_number` quando aplicável; `previous_status`, `new_status`, `event_type`, `reason`, `created_at`; histórico append-only. Distinguir estados de Saga e de step por campo de categoria ou estrutura equivalente. |
| `processed_messages` | Inbox do Payment. |
| `outbox_events` | Outbox do Payment. |

### 7.2. Schema `balance`

| Tabela | Campos principais e constraints |
|---|---|
| `accounts` | `id` PK; `available_balance` e `reserved_balance` NOT NULL e >= 0; timestamps. |
| `reservations` | `id` PK; `account_id` FK local; `saga_id` UNIQUE NOT NULL; `amount` > 0; `status` (`RESERVED`, `CONFIRMED`, `RELEASED`); timestamps. |
| `processed_messages` | Inbox do Balance. |
| `outbox_events` | Outbox do Balance. |

### 7.3. Schema `settlement`

| Tabela | Campos principais e constraints |
|---|---|
| `settlements` | `id` PK; `saga_id` UNIQUE NOT NULL; `barcode` (44); `amount` > 0; `status` (`PROCESSING`, `SETTLED`, `FAILED`); `failure_reason`, `created_at`, `updated_at`, `settled_at`. `NOT_FOUND` é resultado de consulta, não estado da tabela. |
| `processed_messages` | Inbox do Settlement. |
| `outbox_events` | Outbox do Settlement. |

### 7.4. Tabelas técnicas por schema

- `processed_messages`: `message_id` PK, `saga_id`, `message_type`, `processed_at`. Registra mensagens efetivamente processadas e commitadas.
- `outbox_events`: `id` UUID PK (corresponde a `messageId`), `saga_id`, `event_type`, `topic`, `payload` JSONB (envelope completo), `status` (`PENDING`, `PUBLISHED`, `SUSPENDED`), `attempts`, `last_error` (código sanitizado), `created_at`, `published_at`, `next_attempt_at`. Índice em status/next_attempt_at ordena pendências elegíveis; SUSPENDED não entra em polling automático. Manter envelope/ID para retomada.

Total previsto: 13 tabelas (6 em Payment, 4 em Balance, 3 em Settlement). Não requer banco adicional.

## 8. Idempotência, concorrência e consistência

### 8.1. RNF01/RNF02 — API de criação

A chave de idempotência representa uma solicitação lógica, não um boleto único. Na V1 sem autenticação, a chave é global; em produção precisaria ser vinculada à identidade/conta autorizada. Uma chave nova pode representar outra operação; não é prometida deduplicação entre chaves distintas.

1. Validar forma do request e construir representação canônica determinística dos seus campos (incluindo `contaId` e código normalizado com seus DVs preservados). Gerar SHA-256 dessa representação. Formatação equivalente na mesma representação gera o mesmo hash; 44 versus 47/48 são distintas. Usar a serialização definida no §4.1.
2. Em transação local, tentar inserir `payments` com restrição única em `idempotency_key` (`INSERT ... ON CONFLICT DO NOTHING RETURNING id` ou mecanismo equivalente).
3. Apenas o vencedor cria Saga `RECEBIDO`, step 1, histórico inicial e Outbox `ValidatePayment` na mesma transação; após commit, `202`.
4. O concorrente que não inseriu lê o registro vencedor (nova consulta após o conflito, sob READ COMMITTED ou em nova transação apropriada), compara hash e retorna `200` com a Saga original ou `409` se divergente.
5. Não implementar `SELECT` seguido de `INSERT` sem constraint; não depender de synchronized/lock de JVM. Se a transação vencedora abortar, não pode deixar uma Saga parcialmente criada.

### 8.2. Invariantes do Balance

| Operação | Saldo disponível | Saldo reservado | Reserva |
|---|---|---|---|
| Reservar X | -X | +X | `RESERVED` |
| Confirmar X | sem alteração | -X | `CONFIRMED` |
| Liberar X | +X | -X | `RELEASED` |

Exemplo: conta com R$ 1.000 disponíveis e R$ 0 reservados. Reservar R$ 300 → 700/300. Confirmar → 700/0 (total final R$ 700). Liberar, alternativamente → 1.000/0. A soma disponível + reservado não muda durante reserva/liberação, mas diminui na confirmação.

- Na transação do participante, bloquear a linha da conta (`SELECT ... FOR UPDATE`) e verificar/inserir ou atualizar a reserva; manter ordem de locks consistente e transações curtas. Não segurar lock durante espera de Kafka ou de outra etapa.
- Validar saldo disponível suficiente e valor positivo sob lock. A constraint de saldos não negativos reforça a invariante.
- `saga_id` único na reserva: novo comando semanticamente equivalente não movimenta novamente. Guardas permitem apenas `RESERVED → CONFIRMED` ou `RESERVED → RELEASED`. Repetições compatíveis retornam resultado original; comandos divergentes ou conflitantes não revertem um terminal e são registrados.
- Lock pessimista foi escolhido para a conta por sua simplicidade para serializar alterações concorrentes. Não é alegação de que haverá milhares de requisições no case. Alternativa: update condicional atômico ou lock otimista com retry; medir contenção em produção.

### 8.3. Invariantes do Settlement e do orquestrador

- Uma liquidação lógica por `saga_id` (unique); resultados persistidos antes de serem comunicados. Uma mensagem repetida ou um novo comando com mesmo ID de operação e mesmos dados não aciona segunda liquidação. Payload divergente é conflito, não nova operação.
- Um estado `FAILED` do simulador representa falha definitiva, nunca timeout. `SETTLED` é terminal no participante; não inventar estorno para resolver inconsistência de comunicação.
- O Payment verifica `sagaId`, step, evento, versão e transição permitida. Usa `@Version` ou atualização condicionada pela versão para concorrência entre resultados e timeout/reconciliação. Em conflito, rollback inclusive Inbox/Outbox; nova leitura e reavaliação do evento. Estados terminais não retrocedem.
- A Saga fornece consistência de negócio por coordenação e compensação eventual, não isolamento ACID global. Compensação é uma nova ação de domínio, não rollback SQL de uma transação remota já commitada.

## 9. Transactional Inbox e Outbox

### 9.1. Problema — dual write

Se gravarmos o banco e publicarmos diretamente ao Kafka sem atomicidade entre ambos, uma queda pode deixar mudança persistida sem mensagem (ou mensagem sem mudança). A V1 registra intenção de publicação no mesmo commit da mudança local. O broker é acionado após o commit por um publisher simples, reutilizável, com polling `@Scheduled`.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer
    participant D as Banco do módulo
    participant P as Publisher Outbox
    K->>C: Comando / resultado (messageId)
    C->>D: BEGIN; Inbox + regra de domínio + Outbox
    D-->>C: COMMIT
    C-->>K: Confirma offset
    P->>D: Lê Outbox pendente
    P->>K: Publica envelope com messageId estável
    K-->>P: Confirma publicação
    P->>D: Marca PUBLISHED
```

- Para cada mensagem válida, em **uma transação local**, tentar registrar a Inbox, aplicar efeitos/estado e criar o Outbox de resposta ou próximo comando. Em rollback, nada fica registrado como processado.
- Confirmar offset só depois do commit, usando configuração que não confirme registros anteriores não processados da mesma partição. ACK prematuro perde a garantia.
- Redelivery da mesma mensagem encontra Inbox: confirmar sem reprocessar o efeito. A resposta original permanece durável no Outbox; uma solicitação semanticamente equivalente com novo messageId produz uma resposta equivalente com novo messageId e causationId do comando recebido, sem repetir o efeito. Para reserva/confirmar/liberar/liquidar, recuperar a identidade e o resultado persistido; a validação pura é determinística. Não criar nova liquidação como estratégia de retry após resultado incerto.
- Publisher lê pendências, publica, aguarda confirmação do broker e só então marca `PUBLISHED`. Falha antes do ACK deixa a linha pendente. Falha depois do ACK e antes de marcar pode gerar duplicidade: a Inbox e as guardas de domínio absorvem isso.
- V1 considera um publisher por aplicação. V2 precisa de coordenação entre instâncias (claim/lease ou mecanismo equivalente, com recuperação do claim). Não assumir exclusividade por `@Scheduled` em múltiplas réplicas. Após três tentativas de publicação (incluindo a inicial), marcar o registro SUSPENDED e last_error, sem descartar ou alterar o resultado de negócio. Retomar conforme §10.3.

## 10. Resiliência, timeout e recuperação

### 10.1. Política proposta e configurável para o ambiente local

| Parâmetro | Valor inicial proposto | Finalidade |
|---|---|---|
| Tentativas por ciclo | 3 no total (1 inicial + 2 retries) | Impedir loops ilimitados. |
| Backoff | 1 s, 2 s | Reduzir carga em falha transitória. |
| Timeout de publicação Kafka | 5 s | Limite da espera de confirmação de envio. |
| Timeout de lock do banco | 3 s | Evitar espera indefinida por lock. |
| Espera de resultado de etapa | 10 s | Identificar operação pendente; não determinar falha. |
| Espera da consulta de liquidação | 5 s | Limitar ciclo de reconciliação e reagendar. |

Os valores são parâmetros de demonstração, não SLA validado. Persistir tentativas, deadline e próxima execução. Usar relógio configurável nos testes. Separar os três ciclos:

- **Publisher:** até 3 tentativas de publicação por linha Outbox, sempre com mesmo messageId, backoff 1 s/2 s, depois SUSPENDED. Contador persistido; não sobrepor retry infinito do produtor.
- **Consumer:** até 3 tentativas locais (1 + 2 retries) em falhas técnicas transitórias, rollback e nenhum ACK até commit. Se persistir, parar/pausar o container de consumo afetado sem avançar offset; registrar erro e recuperar mediante reinício controlado. Não continuar consumindo registros posteriores da mesma partição. Mensagens estruturalmente inválidas não são retry de negócio: parar, registrar diagnóstico sanitizado e exigir ação operacional; a V1 não oferece DLQ automática.
- **Orquestrador:** para etapas 1, 2, 4 e 5, até 3 comandos lógicos equivalentes por ciclo (cada reexecução com novo messageId e mesmos dados de negócio, reuso de sagaId/reservationId); step 3 não emite outro SettlePayment por timeout, mas até 3 QuerySettlement por ciclo. Antes de nova tentativa, reservar o próximo attempt/Outbox em transação com guarda da versão da Saga; aplicar backoff e deadline persistidos. Se o comando anterior ainda estiver PENDING/SUSPENDED no Outbox do Payment, não gerar outro comando de negócio equivalente: aguardar o envio ou exigir recuperação controlada. Exceção: QuerySettlement pode consultar o estado incerto uma vez detectado timeout da liquidação, mesmo se a publicação de SettlePayment não tiver ACK; NOT_FOUND continua não definitivo.
- No GET, `recoveryRequired=true` quando o step corrente necessita intervenção após suspensão/esgotamento; não é novo estado global. Até esse ponto, `SETTLEMENT_OUTCOME_UNKNOWN` indica incerteza e recoveryRequired=false. Registrar motivo do step e manter a causa original de uma compensação na Saga. Limpar motivo técnico/flag de recuperação quando a etapa for resolvida ou retomada; preservar histórico.

| Tipo de falha | Tratamento |
|---|---|
| Transitória (indisponibilidade Kafka/DB, lock ou erro técnico recuperável) | Rollback da transação local ou Outbox pendente; retry limitado com backoff; não publicar resultado definitivo de negócio. |
| Definitiva de negócio (DV inválido, saldo insuficiente, liquidação inequivocamente rejeitada) | Não repetir semanticamente a operação; registrar motivo e executar transição correspondente. |
| Resultado de liquidação incerto | Não repetir a liquidação cegamente, nem liberar saldo. Consultar por `sagaId`; resultado confirmado governa a próxima etapa. |
| Retry esgotado | Conservar estado e pendências duráveis, registrar alerta/motivo. Recuperação controlada; não confirmar mensagem perdida nem marcar operação terminal sem evidência. |

### 10.2. Cenário B — resultado perdido

1. Settlement grava `SETTLED`, mas o resultado correspondente não chega ao Payment (falha simulada de entrega/resposta). A reserva permanece `RESERVED`.
2. Deadline de step 3 expira. Payment mantém `LIQUIDACAO_ENVIADA`, step 3 `EXECUTANDO`, `failureReason=SETTLEMENT_OUTCOME_UNKNOWN` e `reconciliation_required=true`.
3. Payment emite `QuerySettlement` por Outbox. O consumidor consulta seu próprio banco e retorna `SettlementStatusReported`.
4. Se `SETTLED`, o orquestrador avança a `LIQUIDADO` e envia `ConfirmBalance`; se `FAILED` definitivo, inicia a compensação. `PROCESSING`/`NOT_FOUND` mantêm a operação pendente, com novas consultas limitadas e recuperação visível se esgotadas.
5. Resposta original tardia ou resultado repetido não pode criar uma nova confirmação nem reabrir Saga terminal. `failureReason` temporário é removido se a incerteza for resolvida com sucesso; o histórico preserva o ocorrido.

O simulador deve conseguir persistir o resultado independente da entrega ao orquestrador. Para demonstrar B, silenciar/atrasar deliberadamente a publicação de `PaymentSettled` no cenário de teste e permitir a consulta; não representar uma falha de liquidação quando o pagamento foi processado. O Outbox normalmente entregará o resultado quando o transporte retornar.

### 10.3. Recuperação após restart — mecanismo V1

- Preservar volumes de PostgreSQL e Kafka. Ao subir, publisher retoma PENDING elegíveis e o orquestrador verifica steps não terminais com deadline/next_attempt_at vencidos via um único scheduler simples e transações curtas. Usar versão da Saga para evitar colisão com a chegada de resultados. Ignorar steps finalizados e aqueles com recovery_required=true; na etapa incerta, consultar por sagaId. Em resultado conclusivo tardio, aceitar transição válida mesmo se a etapa estiver suspensa tecnicamente; não reabrir estado terminal.
- Após esgotar as três tentativas/consultas do ciclo de negócio conforme §10.1, marcar recovery_required=true, conservar o status não terminal e registrar reason code STEP_RETRY_EXHAUSTED (ou RECONCILIATION_RETRY_EXHAUSTED para step 3) no step e histórico. Para etapa 3 manter reconciliation_required=true. Para confirmação/liberação pendentes, manter LIQUIDADO/COMPENSANDO e recuperar o mesmo reservationId. No GET, failureReason mantém SETTLEMENT_OUTCOME_UNKNOWN em step 3, ou STEP_RETRY_EXHAUSTED nas outras etapas quando não houver falha definitiva de negócio; para COMPENSANDO preservar a causa definitiva na Saga e expor motivo técnico específico no step.
- **Retomada local e controlada (sem nova API):** incluir no README um procedimento/script administrativo executado com aplicação parada, depois de investigar e corrigir a causa. Para Outbox SUSPENDED, reativar somente a linha selecionada: PENDING, attempts=0, next_attempt_at=agora, sem alterar id/envelope. Para step suspenso, recuperar o mesmo sagaId/step ainda não terminal, remover apenas a flag recovery_required e reiniciar o contador do ciclo/deadline (próxima execução imediata); scheduler reavalia guardas e estado, reaplica comando idempotente de validação/reserva/confirmação/liberação ou consulta liquidação. Nunca reenviar SettlePayment em resposta à mera incerteza; reativar sua linha Outbox original é retry de transporte da mesma identidade, não nova liquidação. Nunca mudar saldos, reservation status, settlement status ou Saga terminal por script. Registrar intervenção na transição/histórico/log.
- Quando o listener foi interrompido por erro técnico, corrigir a causa e reiniciar o consumo no offset ainda não commitado. No caso de mensagem irrecuperável estruturalmente inválida, a parada e o alerta são a limitação explícita da V1: não automatizar skip nem descartar; tratamento controlado ou quarentena com DLQ fica na V2. Esse bloqueio de disponibilidade local é preferível a confirmar mensagem sem garantia.
- A aplicação é local e de uma única instância. Na V2, coordenar publishers/schedulers distribuídos, contabilizar tentativas duráveis de consumo, DLQ e controle de acesso da operação administrativa. Na V1, restart pode reiniciar o contador local do listener, mas não os contadores persistidos do Outbox/step.

### 10.4. Circuit Breaker e DLQ (evolução)

Circuit Breaker faria sentido ao chamar um liquidador externo por rede: abrir por taxa/volume mínimo de erros técnicos ou timeouts em uma janela; enquanto aberto, não iniciar novas chamadas a esse destino; após intervalo, half-open com poucas tentativas de prova e retornar a closed se saudável. Erros de negócio não entram na taxa de falhas. Limiares precisam de dados reais. Circuit Breaker não determina o resultado de operações já em curso e não substitui reconciliação. Na V1, a liquidação é simulada e assíncrona via Kafka, portanto não é necessário adicionar a biblioteca.

DLQ com motivo, identidade original e procedimentos de reprocessamento seria útil para mensagens inválidas/incapazes de processar, preservando o contexto e observabilidade. Reprocessar com a mesma identidade, não fazer novo efeito financeiro. Na V1, falha técnica esgotada não será descartada: pausar/suspender com evidência e retomar controladamente. DLQ completa é opcional.

## 11. ADRs — registro consolidado das decisões

As decisões abaixo são o resumo arquitetural para o case. Se houver ADRs já mantidos no repositório, preservá-los e sincronizar o conteúdo, em vez de duplicar a manutenção.

### ADR-001 — Monólito modular em vez de microserviços na V1

**Contexto:** case local, tempo limitado e exigência de demonstrar Saga e falhas; não existe requisito de deploy ou escala independente.

| Alternativa | Avaliação |
|---|---|
| Monólito tradicional | Menos infraestrutura, mas risco de misturar responsabilidades e demonstrar tudo como uma transação única. |
| Monólito modular | Limites claros e um único deploy, com Kafka real e commits isolados para demonstrar as garantias. |
| Microserviços (Payment, Balance, Settlement) | Maior fidelidade ao isolamento distribuído, mas mais builds, configuração, rede, observabilidade e testes de integração. |

**Decisão:** monólito modular na V1, com separação lógica por domínio e schema. Extrair serviços na V2 somente quando houver necessidade real de escala, autonomia ou isolamento.

**Consequências:** reduzir tempo de configuração e facilitar reproduzir cenários. Aceitar um único ponto de falha de processo e banco compartilhado; não alegar isolamento físico nem disponibilidade de produção.

### ADR-002 — Kafka em vez de RabbitMQ

**Contexto:** ambos atendem à mensageria obrigatória. A escolha não depende de uma volumetria hipotética.

| Alternativa | Avaliação |
|---|---|
| Kafka | Log retido, replay, consumer groups, partições e familiaridade com arquitetura orientada a eventos. |
| RabbitMQ | Também atende ao fluxo; roteamento, filas de trabalho e ACK/NACK são naturais para comandos. Pode ser mais simples neste recorte. |

**Decisão:** Kafka com quatro tópicos, chave `sagaId`, JSON e grupos de consumo explícitos. A decisão explora retenção/replay e se alinha ao contexto técnico da vaga; não significa que RabbitMQ seja inadequado.

**Consequências:** lidar com offsets, partições, atraso e duplicidade; preservar invariantes fora do broker. Retenção não é auditoria permanente, e replay não é automaticamente seguro sem idempotência.

### ADR-003 — PostgreSQL como armazenamento transacional

**Contexto:** operações requerem constraints, concorrência no saldo, histórico e transações locais.

| Alternativa | Avaliação |
|---|---|
| PostgreSQL | Transações ACID, constraints, locking, tipos monetários exatos e schemas. |
| MySQL | Alternativa relacional igualmente viável para o escopo; exige adequar detalhes de schema e SQL. |
| MongoDB | Também suporta transações e índices únicos; requer modelagem documental adequada das invariantes financeiras. |

**Decisão:** PostgreSQL, uma instância e três schemas, com migrations. A modelagem relacional é natural para as invariantes e os relacionamentos locais do case.

**Consequências:** dependência de banco compartilhado e necessidade de gerir contenção/locks; separação lógica não substitui isolamento de instâncias. Não alegar que outros bancos não suportam ACID.

### ADR-004 — Transactional Inbox/Outbox

**Contexto:** tanto a gravação local quanto a publicação precisam sobreviver a falhas entre operações. Kafka e PostgreSQL não compartilham a mesma transação de negócio.

**Alternativas:** publicação direta (simples, mas dual write inseguro), transação distribuída (complexidade injustificada), Outbox via CDC (mais componentes) ou Outbox por polling.

**Decisão:** Inbox/Outbox por schema, polling simples e ACK após commit. `messageId` estável e constraints para efeitos únicos. Implementar na V1 como diferencial que melhora a consistência.

**Consequências:** tabelas adicionais, latência de polling, mensagens duplicadas possíveis, política de retenção e necessidade de recuperação/monitoramento. V1 assume publisher único.

### ADR-005 — Retry, timeout e reconciliação segura

**Contexto:** resultado desconhecido não equivale a falha confirmada, especialmente em pagamentos.

**Alternativas:** falhar/compensar imediatamente (incorreto para resultado incerto), repetir indiscriminadamente (risco de duplicidade), esperar sem limite (sem previsibilidade) ou retry limitado + consulta do estado real.

**Decisão:** retry/backoff configurável e limitado; persistir pendência e reconciliar usando o identificador da operação. Compensar somente se a falha definitiva estiver comprovada. Aceitar intervenção controlada após esgotar as tentativas; não esconder operações pendentes.

**Consequências:** operações podem permanecer pendentes e reservar saldo por mais tempo; é um trade-off consciente a favor da segurança financeira. Exige observabilidade e mecanismo de recuperação.

### Complemento — orquestração versus coreografia

**Orquestração** foi determinada pelo desafio. Centralizar as decisões do fluxo em máquina de estados persistida torna visíveis as etapas, resultados, compensações e deadlines. O custo é concentrar a coordenação em um componente que precisa ser resiliente e que conhece o processo. Não significa necessariamente um único servidor sem redundância.

**Coreografia** permitiria aos participantes reagir a eventos e evoluir de forma mais autônoma, mas pode dificultar a visualização do fluxo completo, das compensações e da recuperação. É uma alternativa plausível em outras jornadas; não é requisito implementá-la neste case.

## 12. Estratégia de testes, evidências e observabilidade

### 12.1. Matriz de aceitação

| ID | Caso | Evidência esperada |
|---|---|---|
| T01 | Boleto bancário e arrecadação (44/47/48) válidos | Normalização, conversão e DVs corretos; resposta de consulta. |
| T02 | Entrada malformada ou DV inválido (incluindo DV específico da linha digitável) | Formato rejeitado; consulta `422` para DV inválido; Saga `REJEITADO` quando entrada passa formato mas falha validação. |
| T03 | Happy path | `202` rápido e posterior `CONCLUIDO`, steps 1–4 sucesso, uma reserva confirmada, um pagamento liquidado. |
| T04 | Saldo insuficiente | `REJEITADO`, sem liquidação e sem reserva ativa. |
| T05 — A | Reserva OK + falha de liquidação confirmada | `COMPENSADO`, step 3 falha e step 5 sucesso; saldo original restaurado, uma única liberação, nenhum step 4. |
| T06 — B | Liquidação efetiva + resposta não recebida | `LIQUIDACAO_ENVIADA`, step 3 em execução, reserva preservada; consulta confirma `SETTLED` e Saga finaliza sem duplicar efeito. |
| T07 — C | Redelivery após commit (reserva, liquidação, liberação, confirmação e resultado) | Mesmo estado/valor, nenhuma duplicação, offset tratado corretamente. |
| T08 — D | Duas requisições simultâneas com a mesma chave e corpo | Uma linha `payments`, uma Saga, um comando inicial, mesmo `sagaId`; uma nova e uma resposta idempotente. |
| T09 | Repetição HTTP com payload divergente | `409`, sem segunda Saga. |
| T10 | Duas Sagas distintas disputando saldo insuficiente para ambas | Apenas uma reserva bem-sucedida, sem saldo negativo; não depende da mesma partição Kafka. |
| T11 | Reinicializar aplicação após commit de estado | GET conserva status e steps; pendências recuperáveis após restart. |
| T12 | Falha transitória de DB/Kafka e retry esgotado | Rollback/pendência conforme o ponto de falha; backoff limitado; nenhum descarte silencioso nem conclusão falsa. |
| T13 | Queda entre publicação do Outbox e marcação PUBLISHED | Reenvio do mesmo `messageId`, apenas um efeito lógico. |
| T14 | Consultas de liquidação `PROCESSING`/`NOT_FOUND` | Step 3 permanece não terminal, sem `ReleaseBalance`; após limite, recuperação visível. |
| T15 | Resultado tardio/duplicado ou concorrente com timeout | Máquina de estados protege transições; não duplica comando seguinte nem reabre estado terminal. |
| T16 | Falha técnica ao confirmar ou liberar | Saga conserva `LIQUIDADO`/`COMPENSANDO`; reprocessamento seguro. |
| T17 | Logs de uma Saga com falha | Correlação ponta a ponta, motivo sanitizado e sem código de barras, dados de conta ou chave de idempotência em claro. |

### 12.2. Pirâmide e implementação dos testes

- **Unitários:** normalização/DVs, transições e guardas da máquina de estados, cálculo de saldo e políticas de erro. Testar decisões sem Kafka real quando a unidade for pura.
- **Integração:** migrations, constraint de idempotência, locks e reserva concorrente, Inbox/Outbox e interação Kafka real. Evitar substituir os testes de concorrência e commit por simples mocks.
- **End-to-end:** API → Kafka → módulos → GET + estado persistido. Priorizar T03, T05–T09 e T11. Para evitar flakes, aguardar condição por polling com deadline (não sleeps arbitrários); nos testes técnicos de timeout usar clock/configuração controlada.
- Usar dados fictícios e cenários deterministicamente habilitados por configuração/fixtures de teste, sem introduzir parâmetros de testes nos contratos públicos. Restaurar base entre cenários e capturar evidências dos resultados.

### 12.3. Observabilidade mínima

Logs estruturados: `timestamp`, `level`, `sagaId`, `correlationId`, `messageId` quando houver, `messageType`, `step`, `previousStatus`, `newStatus`, `attempt`, `reasonCode`. Logar início/fim da etapa, transição, timeout, repetição detectada e suspensão de retry. Não registrar payload completo, dados reais, conta, código de barras ou chave de idempotência em texto aberto.

Métricas futuras: Sagas pendentes por estado/idade, latência fim a fim, compensações, reconciliações, mensagens Outbox com atraso, erros por participante e lag dos consumidores. O enunciado exige logs; métricas e tracing adicionais não devem bloquear a entrega.

## 13. Evolução arquitetural — V2 (não implementar no case)

### 13.1. Extração incremental

Se Balance e Settlement exigirem deploy, escala e disponibilidade independentes, evoluir os limites existentes para três serviços (Payment/Orchestrator, Balance, Settlement). Cada serviço teria seu próprio banco lógico/físico, migrations, publisher e consumidor. Os contratos de Kafka e a semântica de Saga são preservados, mas a extração exige redesenhar configuração de rede, observabilidade e operação; não é um esforço automático.

```mermaid
flowchart LR
 C[Cliente/API] --> P[Payment / Orchestrator]
 P --> D1[(DB Payment)]
 P <-->|Kafka| K[(Broker gerenciado)]
 B[Balance Service] <-->|Kafka| K
 S[Settlement Service] <-->|Kafka| K
 B --> D2[(DB Balance)]
 S --> D3[(DB Settlement)]
```

### 13.2. Proposta resumida AWS

| Capacidade | Possível solução | Racional e ressalva |
|---|---|---|
| Execução | ECS Fargate, imagens ECR, ALB para API | Operação de containers sem administrar servidores; implantar o monólito primeiro se a extração não for necessária. EKS é alternativa se houver plataforma Kubernetes existente. |
| Banco | RDS PostgreSQL Multi-AZ | Persistência transacional e failover; separar bancos por serviço quando justificável; backups e restauração testada. |
| Mensageria | Amazon MSK, brokers distribuídos em AZs | Preservar contratos Kafka e replay; configurar replicação, `min.insync.replicas` e políticas de segurança/retention de acordo com requisitos. |
| Segurança | VPC/subnets privadas, Security Groups, IAM, Secrets Manager, KMS | Menor privilégio, credenciais fora do código, criptografia em trânsito/repouso. API autenticada e autorizada em produção. |
| Disponibilidade | Múltiplas instâncias da API e consumidores, health checks, autoscaling e multi-AZ | Exige publisher e recovery coordenados, conexões/retries e teste de failover. Evitar pontos únicos de falha. |
| Observabilidade | CloudWatch, OpenTelemetry/tracing e alarmes | Acompanhar falhas e Sagas pendentes, correlação e tempo de recuperação. |

Não provisionar recursos AWS, não apresentar custos ou SLOs sem requisitos. V2 exigiria avaliação de TCO, segurança, compliance, retenção/auditoria e objetivos de recuperação (RPO/RTO). Uma plataforma real de pagamentos demandaria controles adicionais não simulados aqui, como autorização, ledger e integração/reconciliação externas; este case não pretende substituí-los.

## 14. Alinhamentos fechados — baseline 1.1

| Ponto | Decisão registrada | Referência |
|---|---|---|
| DVs e representação | Guardar normalized_code, transportar code na validação; só PaymentValidated devolve barcode e amount. | §4.1, §7, AsyncAPI |
| Hash | UUID da conta em minúsculas + separador + sequência normalizada original; 44/47/48 diferentes não são equivalentes. | §4.1, §8, OpenAPI |
| Envio de liquidação | SALDO_RESERVADO no histórico e LIQUIDACAO_ENVIADA no mesmo commit do Outbox. Sem mudança de Saga no ACK de Kafka. | §5.3 |
| Regras de negócio simuladas | M10/M11 específicos, valor aberto/referência R$ 100,00; vencimento bancário no ciclo moderno, não disponível nos demais; indicar origem por campo. | §4.1, OpenAPI |
| Identidades | reservation_id e settlement_id persistidos na Saga, sem FKs entre módulos. | §7.1 |
| Retry esgotado | Outbox SUSPENDED, step recovery_required, consumidor sem ACK com parada controlada; scheduler e retomada local, sem nova API. | §9–10 |
| Confirmação/liberação | Reexecutar comando equivalente com novo messageId e mesma reserva; responder a partir do estado existente, sem repetir efeito. | §8–10 |
| Validação contratual | YAML sem chaves duplicadas, referências internas, schemas e 43 verificações de exemplos/casos positivos e negativos com JSON Schema Draft 7 (OpenAPI traduzido para checagem local). Validadores completos e geração/integração Java serão verificados no build. | §17 |

Escopo, ADRs, tópicos e estados originais foram mantidos. Versões de documento/contratos passam a 1.1 / 1.1.0; como ainda não há deployment nem consumidores existentes, mantém-se messageVersion=1 para a primeira implementação. Não há obrigação de implementar a V2.

**Decisões complementares para viabilizar o case:** valor fictício fixo, política de vencimento, hash por representação, flag recoveryRequired, parada do consumidor após falha esgotada e script local de retomada. São premissas restritas à simulação, não regras de um banco real. Os diagramas Excalidraw devem refletir esses pequenos ajustes quando atualizados; não foram editados nesta revisão.

## 15. Plano incremental de execução

O prazo sugerido pelo desafio é sete dias, com esforço de referência de 10–14 horas. Esta é uma ordem recomendada, não garantia de tempo. Trabalhar por incrementos testáveis, sem abrir uma frente produtiva da V2.

| Incremento | Entrega | Critério de pronto |
|---|---|---|
| 0. Fechar baseline | Decisões §14 consolidadas no RFC e contratos 1.1; sincronizar diagramas auxiliares quando necessário. | Baseline pronta para implementar; validação completa no build. |
| 1. Fundação | Projeto Spring Boot modular, Docker Compose, Kafka/DB e Flyway. | Executa localmente, tópicos e schemas criados. |
| 2. Boleto | Normalização, validações de DV, consulta simulada. | T01–T02 e contrato REST de consulta. |
| 3. Payment + Saga | Criação, idempotência, máquina de estados, histórico, consulta; integrar Inbox/Outbox do módulo. | T08–T09 e transições unitárias; passo inicial real. |
| 4. Balance | Reserva, confirmação, liberação e locks/constraints. | T04/T10 e testes de repetição. |
| 5. Settlement e fluxo integrado | Simulador persistido, comandos/resultados, confirmação e compensação. | T03/T05; Saga executável ponta a ponta via Kafka. |
| 6. Falhas e recuperação | Inbox/Outbox em participantes, timeout, redelivery, reconciliação, retry. | T06/T07/T11–T16 conforme o recorte; preservar segurança. |
| 7. Entrega | README, comandos curl/Postman, evidências de testes, logs, limitações e ensaio. | Terceiro consegue executar e reproduzir os quatro cenários; link GitHub pronto para apresentação. |

Inbox/Outbox deve ser integrado a cada incremento que cria efeitos/publicações, e não adicionado somente no final. Se houver restrição de tempo, cortar diferenciais (Testcontainers, automações avançadas, tracing, detalhes visuais), nunca excluir os quatro cenários obrigatórios ou prometer garantia sem teste.

### 15.1. Organização sugerida do repositório

```text
README.md
pom.xml
docker-compose.yml
docs/
  RFC.md
  adr/                      # ADRs individuais, se mantidos separadamente
  contracts/
    openapi.yaml
    asyncapi.yaml
  diagrams/                 # Excalidraw e exportações
src/main/java/.../
  boleto/
  payment/
  balance/
  settlement/
  infrastructure/messaging/
src/main/resources/db/migration/
src/test/java/.../          # espelhar os módulos; testes unitários e de integração
```

Esta estrutura é sugestão; não construir boilerplate de arquitetura que não contribua para o comportamento. README deve listar pré-requisitos, versão de Java, configuração, seed de contas fictícias, comandos reais de build/execução/teste, chamadas REST/Kafka para demonstrar casos, como provocar cada falha e como recuperar operação pendente. Registrar a distinção entre implementação, simulação e proposta.

## 16. Roteiro para defesa técnica

### 16.1. Prioridade de avaliação (enunciado)

| Dimensão | Peso | Evidência central |
|---|---:|---|
| Arquitetura e sistemas distribuídos | 25% | Limites claros e ADRs, não quantidade de serviços. |
| Saga e consistência | 20% | Máquina de estados, casos A/B e invariantes de saldo. |
| Mensageria e idempotência | 20% | Inbox/Outbox, casos C/D, concorrência e ACK. |
| Resiliência e falhas | 15% | Timeout ≠ falha, retry limitado e recuperação. |
| Código e testes | 15% | Execução funcional, testes críticos e reprodutibilidade. |
| Observabilidade e documentação | 5% | Logs correlacionados e README. |

### 16.2. Pitch sugerido

> O desafio é garantir a correção do pagamento diante de falhas e duplicidades, não criar uma plataforma de produção. Escolhi um monólito modular para reduzir o custo de desenvolvimento e testes, mantendo limites de domínio e comunicação assíncrona real. A Saga orquestrada persiste cada transição e usa commits locais. Kafka entrega pelo menos uma vez; as constraints, Inbox/Outbox e as regras dos participantes impedem repetir efeitos financeiros. Se a liquidação falhar de forma definitiva, libero a reserva. Se o resultado for desconhecido, consulto antes de decidir. Se houver necessidade de escala ou isolamento independente, posso evoluir os mesmos limites para serviços e infraestrutura AWS.

### 16.3. Perguntas que o desenho deve responder

- Por que monólito modular? Qual falha distribuída ele simula e qual ele não simula?
- Por que Saga se existe apenas um banco físico? Por que não uma única transação SQL?
- O que ocorre se o banco fizer commit e o Kafka estiver indisponível?
- O que ocorre se o consumidor commitou e caiu antes de reconhecer o offset?
- Como duas solicitações com a mesma chave não geram duas Sagas? E duas chaves diferentes concorrendo pelo mesmo saldo?
- Por que timeout não equivale a falha da liquidação? Como o caso B é demonstrado?
- Qual o significado de `LIQUIDADO` e `CONCLUIDO`? Por que `COMPENSANDO` não é terminal?
- Quais são as limitações conhecidas? O que seria necessário para produção e por quê?

## 17. Checklist final de entrega

- [ ] RFC e ADRs alinhados com código, diagramas e contratos validados.
- [ ] RF01–RF06 implementados e demonstráveis; RNF01–RNF07 cobertos.
- [ ] Casos A, B, C e D demonstrados com testes/evidências reais.
- [ ] Happy path e saldo insuficiente exercitados; persistência após reinicialização verificada.
- [ ] Outbox, Inbox, retry, timeout e suspensão não geram duplicidade ou falsa conclusão.
- [ ] README reproduzível, dados fictícios, sem segredos ou dependência de nuvem paga.
- [ ] GitHub e apresentação prontos; candidato consegue explicar todos os trechos com apoio de IA.
- [ ] V2 claramente identificada como proposta, sem alegar implementação inexistente.

**Estado atual:** baseline 1.1 pronta para implementação; as decisões e contratos foram sincronizados e verificados por checagens locais. Nenhuma evidência de execução da aplicação, testes de integração, validação formal completa de OpenAPI/AsyncAPI ou implantação foi produzida. Próximo passo: AGENTS.md e primeiro incremento (fundação).
