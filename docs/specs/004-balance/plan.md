# Plano 004

1. Criar V3 e fixtures em balance. Persistir a decisão original de reserva na Inbox, inclusive rejeições sem reserva. Usar índices únicos e SELECT FOR UPDATE na conta antes da mutação.
2. Reaproveitar envelope, retentativas e publisher em infrastructure.messaging. Cada participante escreve seu próprio Outbox e mantém suas transações. Nenhuma dependência nova.
3. Implementar guardas de reserva e comandos em balance. Integrar resultados em payment com validação de causa, estado, versão e identidade, sem consultas entre schemas.
4. Rodar testes unitários, PostgreSQL concorrente e Kafka no Compose de teste. Cobrir rollback, redelivery, novos IDs, conflitos, T04/T07/T10 e compatibilidade do fluxo 003. Revisar diff e atualizar README.
