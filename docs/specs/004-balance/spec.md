# 004 — Balance

Escopo aprovado. Referências: [RFC §§5–10 e 12](../../RFC.md), [AsyncAPI v1.1.0](../../contracts/asyncapi.yaml) e [consulta da Saga](../../contracts/openapi.yaml).

## Critérios verificáveis

- V3 cria accounts, reservations, processed_messages e outbox_events em balance. Usar UUID, NUMERIC(19,2), saldos não negativos, uma reserva por Saga e contas fictícias determinísticas.
- Consumir balance.commands no grupo balance-command-consumer. ReserveBalance bloqueia a conta, transfere disponível para reservado e responde BalanceReserved. Conta inexistente ou saldo insuficiente produz BalanceRejected definitivo e reproduzível (T04).
- ConfirmBalance consome o reservado. ReleaseBalance devolve o reservado ao disponível. Apenas RESERVED pode mudar. Repetição equivalente com novo ID responde com a identidade persistida. Duplicata de transporte não repete efeito ou resposta. Conflito fica registrado sem movimentação ou falsa rejeição (T07).
- Inbox, alteração e Outbox em uma transação local. Falha técnica desfaz tudo. T10 disputa saldo em conexões reais. Publicar em saga.results com chave sagaId e correlação original após commit.
- Payment processa reserva com guarda de versão. No sucesso, registrar SALDO_RESERVADO, gravar LIQUIDACAO_ENVIADA, step 3 e SettlePayment no mesmo commit. Rejeição termina em REJEITADO no step 2. Resultados de confirmação/liberação exigem a etapa e reserva correspondentes.

Sem implementação de Settlement, sucesso artificial, reconciliação ou alteração de contratos.
