# Plano 002

1. Em br.com.boleto.boleto, separar a normalização da validação pura e implementar os cálculos de DV. Expor o resultado imutável com código canônico e BigDecimal para reutilização sem Spring.
2. Em br.com.boleto.payment.api, adaptar somente a consulta HTTP ao contrato e mapear erros localmente. Manter regras em Boleto, sem dependências novas.
3. Usar JUnit 5 para vetores e fronteiras e MockMvc para integrar JSON, controlador e regras reais. Executar mvn test e mvn clean verify com a infraestrutura da fundação.
4. Conferir o diff, preservar os contratos e a edição preexistente do Compose. Registrar exemplo e resultados no README.
