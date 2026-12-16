# Plano 003

1. Criar V2 com seis tabelas em payment, constraints e índice de polling. Usar JdbcTemplate e transações Spring existentes para ON CONFLICT, JSONB e atualização por versão.
2. Adaptar as duas rotas em payment.api. Separar a criação e consulta da lógica de transição. Usar Boleto.normalize no POST e Boleto.validate somente no consumidor.
3. Gravar envelopes v1 na transação de origem. Publicar fora dela por polling local e consumir com os grupos do AsyncAPI. Aplicar Inbox, guarda de versão e histórico na mesma transação. Limitar tentativas de transporte conforme RFC §10.
4. Testar guardas isoladas, requisições concorrentes, conflitos, rollback, redelivery, histórico e reinício com PostgreSQL e Kafka reais. Executar mvn test e mvn clean verify. Revisar diff e documentar limites e comandos.
