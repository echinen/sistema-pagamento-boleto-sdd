# Plano de implementação — 001

Aprovado para implementação. A fundação segue a [RFC-001 v1.1](../../RFC.md) e os quatro tópicos do [AsyncAPI v1.1.0](../../contracts/asyncapi.yaml). As rotas do [OpenAPI v1.1.0](../../contracts/openapi.yaml) ficam para os próximos incrementos.

1. Verificar JDK 21, acesso ao Docker e resolução de dependências. Selecionar versões compatíveis e fixá-las no pom.xml, Maven Wrapper e docker-compose.yml.
2. Criar o ponto de entrada Spring Boot e application.yml com configuração externalizada. Usar Spring Data JPA, Flyway, driver PostgreSQL, Spring Kafka e suporte de testes JUnit 5. Desabilitar geração automática de DDL.
3. Configurar PostgreSQL e Kafka no Compose. Criar os três schemas em src/main/resources/db/migration/V1__create_schemas.sql e declarar os quatro tópicos em infrastructure/messaging com Spring Kafka.
4. Executar docker compose config e docker compose up -d. Usar ./mvnw test e ./mvnw verify com testes de integração contra as dependências locais. Consultar o catálogo PostgreSQL, histórico Flyway e metadados via Kafka AdminClient antes e depois de reiniciar o contexto. Verificar propriedades efetivas dos clientes. Não apagar volumes.
5. Revisar o diff e registrar comandos, resultados e limitações no README.

