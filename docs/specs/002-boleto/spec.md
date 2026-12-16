# 002 — Consulta de boleto

Escopo aprovado. Referências: [RFC §§4.1 e 12](../../RFC.md), [OpenAPI](../../contracts/openapi.yaml) e [AsyncAPI](../../contracts/asyncapi.yaml). Cobertura de RF01–03, T01 e parcela síncrona de T02.

## Critérios de aceite

- POST /boletos/consulta aceita um objeto com apenas codigo textual. Até 100 caracteres ASCII, removendo somente espaços, pontos e hífens. Restam 44, 47 ou 48 dígitos com DVs originais. Corpo ou formato inválido retorna 400.
- Validar os três campos bancários ou quatro blocos de arrecadação antes de recompor os 44 dígitos. Conferir moeda, prefixo, segmento, identificador, DV geral e valor efetivo conforme a RFC. DV ou regra inválida retorna 422. Erros seguem ProblemDetail sem ecoar a entrada.
- Retornar 200 com código canônico, tipo, Empresa Simulada, valor com duas casas, vencimento e origens. Aplicar o ciclo de 22/02/2025 e simular R$ 100,00 para valor bancário aberto ou referência 7/9.
- As representações equivalentes produzem a mesma consulta. Testar os nove vetores da RFC, exceções de M11 e limites de entrada e de dados simulados.

Sem efeitos externos, Saga, pagamentos, eventos ou reserva. A validação assíncrona de T02 pertence ao próximo incremento.
