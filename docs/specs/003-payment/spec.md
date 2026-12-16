# 003 — Payment e orquestração

Escopo aprovado. [RFC §§4–10 e 12](../../RFC.md), [OpenAPI](../../contracts/openapi.yaml), [AsyncAPI](../../contracts/asyncapi.yaml).

## Critérios de aceite

- POST /pagamentos aceita apenas contaId UUID, codigo normalizável e Idempotency-Key de 1 a 255 caracteres. Formato inválido retorna 400. Após commit de pagamento, Saga RECEBIDO, VALIDAR pendente, histórico e ValidatePayment, responder 202 com Location.
- T08/D e T09. Sob concorrência, uma chave cria uma única operação. Hash SHA-256 de UUID minúsculo, dois-pontos e representação original normalizada. Repetição equivalente retorna 200 e mesma Location. Divergência retorna 409.
- GET /pagamentos/{sagaId} lê um retrato persistido com valor, steps ordenados, motivo e recoveryRequired. UUID inválido retorna 400 e ausente no banco retorna 404.
- T01/T02 e início de T03. Consumir ValidatePayment e validar com Boleto. PaymentRejected encerra em REJEITADO com motivo. PaymentValidated grava barcode e valor, conclui VALIDAR e cria RESERVAR e ReserveBalance atomicamente em VALIDADO.
- T07 e T11 no recorte Payment. Deduplicar por messageId, proteger estado e versão, registrar transições e sobreviver a reinício. Entrega ao menos uma vez, ACK após commit local no consumidor e marcação após ACK do broker no publisher.

Sem lógica financeira, finais simulados ou processamento de resultados dos demais módulos. Reconciliação e recuperação de comandos lógicos pertencem ao 006.
