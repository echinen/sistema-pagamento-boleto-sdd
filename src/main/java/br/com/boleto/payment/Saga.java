package br.com.boleto.payment;

import java.util.UUID;

record Saga(UUID payment, UUID account, String code, String status, int step, String stepStatus, long version) {
    boolean awaitingValidation() {
        return "RECEBIDO".equals(status) && step == 1
                && ("PENDENTE".equals(stepStatus) || "EXECUTANDO".equals(stepStatus));
    }

    String balanceTarget(String event) {
        if (!"PENDENTE".equals(stepStatus) && !"EXECUTANDO".equals(stepStatus)) return status;
        return switch (event) {
            case "BalanceReserved" -> step == 2 && "VALIDADO".equals(status) ? "LIQUIDACAO_ENVIADA" : status;
            case "BalanceRejected" -> step == 2 && "VALIDADO".equals(status) ? "REJEITADO" : status;
            case "BalanceConfirmed" -> step == 4 && "LIQUIDADO".equals(status) ? "CONCLUIDO" : status;
            case "BalanceReleased" -> step == 5 && "COMPENSANDO".equals(status) ? "COMPENSADO" : status;
            default -> status;
        };
    }

    String settlementTarget(String outcome) {
        if (!"LIQUIDACAO_ENVIADA".equals(status) || step != 3 || !"EXECUTANDO".equals(stepStatus)) {
            return status;
        }
        return switch (outcome) {
            case "SETTLED" -> "LIQUIDADO";
            case "FAILED" -> "COMPENSANDO";
            case "PROCESSING", "NOT_FOUND" -> status;
            default -> throw new IllegalArgumentException("UNEXPECTED_SETTLEMENT_STATUS");
        };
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
