# Plano 006

1. Reutilizar os campos de V2 e a entrega do Outbox. Configurar atraso local de PaymentSettled sem bloquear o publisher.
2. Verificar somente etapas de liquidação vencidas. Reavaliar cada uma em transação curta, proteger por versão e gravar consulta, prazos e histórico atomicamente.
3. Integrar respostas inconclusivas ao backoff. Reutilizar as transições conclusivas do 005 e limpar as pendências.
4. Validar com PostgreSQL e Kafka isolados, incluindo atraso, esgotamento, disputa, reinício e logs. Documentar reprodução e limitações.
