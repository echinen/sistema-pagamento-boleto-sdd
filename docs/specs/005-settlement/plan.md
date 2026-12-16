# Plano 005

1. Criar a migration V4 e o participante settlement. Reaproveitar o publisher, envelope, transações e mecanismo de consumo existentes. Arbitrar SettlePayment por UNIQUE e ON CONFLICT antes de executar o simulador.
2. Validar os cinco formatos do AsyncAPI. Publicar resultados com sagaId como chave e preservar correlação e causa. Consultar a decisão sem depender da entrega do primeiro evento.
3. Integrar resultados em Payment com guarda de versão, etapa, identidade e comando de origem. Concluir o step 3 e criar apenas o próximo step pertinente e seu Outbox. Reusar guardas dos resultados de Balance.
4. Executar testes de domínio, integração PostgreSQL e fluxos HTTP/Kafka isolados no Compose. Verificar reentrega, divergência, rollback, consultas inconclusivas, saldos e ramos terminais. Registrar evidências e limites no README.
