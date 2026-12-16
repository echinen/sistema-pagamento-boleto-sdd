# 001 — Fundação local

Escopo aprovado por Eric. Evidências de execução no [README](../../../README.md).

Uma aplicação Spring Boot em Java 21 deve iniciar localmente com PostgreSQL e Kafka reais. A fundação prepara a infraestrutura compartilhada para os módulos, sem executar pagamentos.

## Critérios de aceite

1. Um checkout limpo permite compilar e testar com Maven Wrapper e JDK 21.
2. O Compose inicia um PostgreSQL e um broker Kafka locais com configurações fictícias.
3. Flyway cria os schemas payment, balance e settlement. Uma segunda inicialização preserva os schemas e não reaplica a migração.
4. O broker contém payment.commands, balance.commands, settlement.commands e saga.results, cada um com três partições e fator de replicação um.
5. A aplicação inicia com produtor idempotente, acks=all e auto-commit do consumidor desativado. Reiniciar a aplicação mantém a topologia.
6. O README registra como iniciar e verificar o ambiente e quais testes foram executados.

## Fora deste incremento

Rotas, mensagens de negócio, tabelas financeiras, validação, Saga, Inbox/Outbox, recuperação e cenários A–D ficam para os incrementos correspondentes. Nenhum comando financeiro será publicado nesta etapa.
