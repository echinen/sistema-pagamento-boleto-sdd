package br.com.boleto.infrastructure.messaging;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

public record Envelope(UUID id, UUID saga, UUID correlation, UUID cause, String type, JsonNode data) {
    public static Envelope parse(ObjectMapper mapper, String key, String json, String topic) {
        try {
            var node = mapper.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json);
            var data = node.required("payload");
            var saga = uuid(node.required("sagaId"));
            var type = node.required("messageType").textValue();
            var cause = node.required("causationId");
            Instant.parse(node.required("occurredAt").textValue());
            require(node.size() == 8 && saga.toString().equals(key) && data.isObject()
                    && node.path("messageVersion").isInt() && node.get("messageVersion").intValue() == 1);
            if ("payment.commands".equals(topic)) {
                require("ValidatePayment".equals(type) && data.size() == 3
                        && data.path("code").asText().matches("([0-9]{44}|[0-9]{47,48})")
                        && data.path("code").isTextual());
                uuid(data.required("paymentId"));
                uuid(data.required("accountId"));
            } else if ("balance.commands".equals(topic)) {
                switch (type) {
                    case "ReserveBalance" -> {
                        uuid(data.required("accountId"));
                        var amount = data.required("amount");
                        require(data.size() == 2 && amount.isNumber() && amount.decimalValue().signum() > 0
                                && amount.decimalValue().stripTrailingZeros().scale() <= 2);
                    }
                    case "ConfirmBalance", "ReleaseBalance" -> {
                        require(data.size() == 1);
                        uuid(data.required("reservationId"));
                    }
                    default -> throw new IllegalArgumentException();
                }
            } else if ("settlement.commands".equals(topic)) {
                switch (type) {
                    case "SettlePayment" -> validatePayment(data);
                    case "QuerySettlement" -> require(data.isEmpty());
                    default -> throw new IllegalArgumentException();
                }
            } else {
                require("saga.results".equals(topic));
                switch (type) {
                    case "PaymentValidated" -> validatePayment(data);
                    case "PaymentSettled" -> {
                        require(data.size() == 2);
                        uuid(data.required("settlementId"));
                        Instant.parse(data.required("settledAt").textValue());
                    }
                    case "SettlementStatusReported" -> validateReport(data);
                    case "BalanceReserved", "BalanceConfirmed", "BalanceReleased" -> {
                        require(data.size() == 1);
                        uuid(data.required("reservationId"));
                    }
                    case "PaymentRejected", "BalanceRejected", "SettlementFailed" ->
                            require(data.size() == 1 && reason(data.path("reason")));
                    default -> throw new IllegalArgumentException();
                }
            }
            return new Envelope(uuid(node.required("messageId")), saga, uuid(node.required("correlationId")),
                    cause.isNull() ? null : uuid(cause), type, data);
        } catch (Exception invalid) {
            throw new IllegalArgumentException("INVALID_MESSAGE");
        }
    }

    private static void validatePayment(JsonNode data) {
        var amount = data.required("amount");
        require(data.size() == 2 && data.path("barcode").isTextual()
                && data.get("barcode").textValue().matches("[0-9]{44}")
                && amount.isNumber() && amount.decimalValue().signum() > 0
                && amount.decimalValue().stripTrailingZeros().scale() <= 2);
    }

    private static boolean reason(JsonNode value) {
        return value.isTextual() && value.textValue().matches("[A-Z][A-Z0-9_]{0,99}");
    }

    private static void validateReport(JsonNode data) {
        require(data.size() == 3);
        var id = data.required("settlementId");
        var failure = data.required("failureReason");
        String status = data.required("status").textValue();
        switch (status) {
            case "NOT_FOUND" -> require(id.isNull());
            case "PROCESSING", "SETTLED", "FAILED" -> uuid(id);
            default -> throw new IllegalArgumentException();
        }
        require("FAILED".equals(status) ? reason(failure) : failure.isNull());
    }

    private static UUID uuid(JsonNode field) {
        UUID id = UUID.fromString(field.textValue());
        require(id.toString().equalsIgnoreCase(field.textValue()));
        return id;
    }

    private static void require(boolean condition) {
        if (!condition) throw new IllegalArgumentException();
    }
}
