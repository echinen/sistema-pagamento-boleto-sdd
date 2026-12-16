package br.com.boleto.payment;

import java.util.UUID;

record Saga(UUID payment, UUID account, String code, String status, int step, String stepStatus, long version) {
    boolean awaitingValidation() {
        return "RECEBIDO".equals(status) && step == 1
                && ("PENDENTE".equals(stepStatus) || "EXECUTANDO".equals(stepStatus));
    }

    String transition(String event) {
        if (!awaitingValidation()) return status;
        return switch (event) {
            case "PaymentValidated" -> "VALIDADO";
            case "PaymentRejected" -> "REJEITADO";
            default -> throw new IllegalArgumentException("UNEXPECTED_RESULT");
        };
    }
}
