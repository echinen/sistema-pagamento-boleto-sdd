# Plano de validação

1. Revisar em modo de leitura a implementação e os testes contra a RFC v1.1 e os contratos.
2. Propagar a correlação existente nas mensagens para os logs de duplicidade, transição, erro e entrega. Ajustar os dados de teste do Outbox.
3. Executar clean verify em cópia isolada, conferir os logs e revisar o diff.
4. Consolidar no README os comandos de execução, exemplos HTTP, consultas SQL, cenários A–D e limites de recuperação.
