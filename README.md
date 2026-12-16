# Pagamento assíncrono de boletos

Monólito modular em Java 21 e Spring Boot 3.5.16. A consulta de boletos é síncrona e usa somente dados fictícios. A infraestrutura inicializa PostgreSQL e Kafka. A consulta não persiste dados nem publica mensagens.

- [Guia de desenvolvimento](AGENTS.md)
- [Escopo e critérios de aceite](docs/specs/001-fundacao/spec.md)
- [Plano e verificações](docs/specs/001-fundacao/plan.md)

## Documentação de referência

- [RFC-001 v1.1](docs/RFC.md) — decisões de arquitetura, regras e testes.
- [OpenAPI v1.1.0](docs/contracts/openapi.yaml) — interface REST.
- [AsyncAPI v1.1.0](docs/contracts/asyncapi.yaml) — mensagens e tópicos Kafka.
- [Desenho do Excalidraw em PNG](docs/diagrams/arquitetura.png) — arquitetura, fluxos da Saga e modelo de dados.

Nos fluxos do desenho, leia `payment.command` como `payment.commands`, conforme o AsyncAPI. A RFC define as transições e os contratos definem as interfaces.

## Executar localmente

Use JDK 21, Docker Compose v2 e acesso à internet na primeira execução. O Maven Wrapper 3.3.4 baixa o Maven 3.9.11. Execute na raiz do repositório, com as portas 5432, 9092 e 8080 livres.

```sh
./mvnw -v
./mvnw test
docker compose config -q
docker compose up -d --wait
./mvnw verify
./mvnw spring-boot:run
```

Confira se o primeiro comando mostra Java 21. O teste de configuração dispensa serviços externos. A fase verify exige as duas dependências reais e aplica migrations. Use apenas um banco local dedicado. O Spring Web mantém o processo HTTP ativo na porta 8080. Uma resposta 404 na raiz é esperada.

O Compose publica as portas apenas em loopback. Por padrão, a aplicação usa PostgreSQL 16.16 em `jdbc:postgresql://localhost:5432/boleto_payment` e Kafka 3.9.1 em `localhost:9092`. Para alterar as conexões, exporte `DB_URL`, `DB_USER`, `DB_PASSWORD` e `KAFKA_BOOTSTRAP_SERVERS` conforme necessário. As credenciais padrão são fictícias. O PostgreSQL inicializa o usuário e a senha somente no primeiro uso do volume.

## Conferir o ambiente

Em outro terminal, verifique os serviços, os schemas e os tópicos.

```sh
docker compose ps
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dn" -c "SELECT version, success FROM flyway_schema_history"'
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

A V1 deve aparecer uma vez com sucesso. Confira os schemas `payment`, `balance` e `settlement`. Os tópicos `payment.commands`, `balance.commands`, `settlement.commands` e `saga.results` devem ter três partições e uma réplica cada. O broker único não tolera a perda do nó. Encerre a aplicação com Ctrl+C e use `docker compose stop` para preservar os volumes.

## Evidências do incremento 001

Em 16/12/2026, com JDK 21, Maven 3.9.11 e Docker Compose v5.8.1, `docker compose config -q` passou e `docker compose ps` mostrou PostgreSQL 16.16 e Kafka 3.9.1 saudáveis.

`mvn clean verify` concluiu com sucesso. Os três testes passaram sem falhas, erros ou testes ignorados.

- KafkaConfigurationTest verificou a idempotência do produtor, acks=all e o auto-commit desativado.
- FoundationIT iniciou a aplicação duas vezes. O Flyway aplicou a V1 uma vez e os três schemas mantiveram seus identificadores.
- KafkaTopicsIT confirmou os mesmos IDs dos quatro tópicos após reiniciar o contexto Kafka, com três partições e uma réplica cada.

A consulta direta ao PostgreSQL confirmou os três schemas e uma única V1 bem-sucedida. A CLI do Kafka confirmou a topologia dos quatro tópicos. Os testes reiniciaram os contextos Spring e mantiveram os contêineres em execução.

## 002 — Consulta de boleto

[Especificação](docs/specs/002-boleto/spec.md) · [Plano](docs/specs/002-boleto/plan.md)

Com a aplicação em execução, use o vetor bancário sintético da RFC.

```sh
curl -i http://localhost:8080/boletos/consulta \
  -H 'Content-Type: application/json' \
  -d '{"codigo":"00191234546789012345767890123457916660000030000"}'
```

A resposta 200 contém o código de barras de 44 dígitos, Empresa Simulada, R$ 300,00 e vencimento em 20/12/2026. Envie o código como texto para preservar zeros iniciais. Formato inválido retorna 400. DV ou regra inválida retorna 422. Ambos usam application/problem+json.

Boleto.normalize mantém os DVs da representação original. Boleto.validate verifica os campos ou blocos, recompõe o código, confere o DV geral e devolve dados imutáveis. O vencimento bancário assume o ciclo de 22/02/2025. Referências e valores bancários abertos simulam R$ 100,00. A consulta não confirma registro ou possibilidade de pagamento real.

Em 16/12/2026, `mvn test` passou com 16 testes. `mvn clean verify` passou com os mesmos 16 e mais 17 de integração. O incremento acrescentou 15 testes de domínio e 15 de MVC, cobrindo os nove vetores da RFC. O JAR também respondeu 200, 400 e 422 em chamadas HTTP locais.
