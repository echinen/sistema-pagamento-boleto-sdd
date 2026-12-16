# 005 — Settlement e integração

Escopo aprovado. Referências: [RFC §§5 a 10 e 12](../../RFC.md), [AsyncAPI](../../contracts/asyncapi.yaml) e [OpenAPI](../../contracts/openapi.yaml).

## Critérios verificáveis

- V4 cria settlements, processed_messages e outbox_events em settlement. Um único registro por saga_id, valor positivo, barcode de 44 dígitos e resultado imutável. Sem efeito externo.
- Consumir SettlePayment no grupo settlement-command-consumer. Sucesso padrão. Uma configuração local opcional identifica o barcode sintético de falha definitiva. Persistir Inbox, decisão e Outbox na mesma transação, antes da entrega.
- T07. Mesmo messageId não reaplica o efeito. Novo ID equivalente devolve a decisão persistida com o mesmo identificador e instante. Dados incompatíveis registram conflito sem nova liquidação ou rejeição de negócio.
- QuerySettlement lê por sagaId, grava apenas Inbox e resposta. NOT_FOUND e PROCESSING não autorizam compensação. SETTLED e FAILED definitivos têm o mesmo tratamento de um resultado direto válido.
- T03. PaymentSettled leva a LIQUIDADO e ConfirmBalance. Apenas BalanceConfirmed conclui. T05. SettlementFailed leva a COMPENSANDO e ReleaseBalance. Apenas BalanceReleased permite COMPENSADO, preservando a causa e o sucesso histórico da reserva.
- Usar Kafka e PostgreSQL reais e conferir GET, etapas, histórico, efeitos financeiros e reentrega. Não alterar contratos nem automatizar o ciclo de recuperação do 006.
