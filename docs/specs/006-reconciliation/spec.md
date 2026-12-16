# 006 — Timeout e reconciliação de liquidação

Recorte aprovado da [RFC §§10–12](../../RFC.md). Manter OpenAPI e AsyncAPI v1.1.0.

- T06/B. Atrasar apenas a publicação original de PaymentSettled por configuração local. Após 10 s sem resultado, preservar reserva e LIQUIDACAO_ENVIADA, registrar SETTLEMENT_OUTCOME_UNKNOWN e consultar por sagaId via Outbox.
- Até três consultas com prazo de 5 s e backoff de 1 e 2 s. Não duplicar consulta pendente ou suspensa. NOT_FOUND e PROCESSING conservam step 3 em execução. No esgotamento, sinalizar recoveryRequired e preservar a possibilidade de resposta conclusiva tardia.
- T11/T14/T15/T17 no step 3. Retomar prazos persistidos, arbitrar concorrência por versão, manter histórico e logs sanitizados. Apenas SETTLED autoriza confirmação e somente FAILED definitivo autoriza compensação.
- Sem nova liquidação por timeout, retry lógico dos steps 1/2/4/5, recuperação administrativa ou mudanças de contrato.
