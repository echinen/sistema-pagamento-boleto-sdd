package br.com.boleto.settlement;

import br.com.boleto.infrastructure.messaging.Envelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
class SettlementProcessor {
    private static final Logger log = LoggerFactory.getLogger(SettlementProcessor.class);
    private final JdbcTemplate db;
    private final SettlementOutbox outbox;
    private final String failureBarcode;
    @Value("${settlement.delay-response-barcode:}")
    private String delayBarcode;
    @Value("${settlement.response-delay-ms:30000}")
    private long delayMs;

    SettlementProcessor(JdbcTemplate db, SettlementOutbox outbox,
                        @Value("${settlement.failure-barcode:}") String failureBarcode) {
        this.db = db;
        this.outbox = outbox;
        this.failureBarcode = failureBarcode;
    }

    private record Settlement(UUID id, String barcode, BigDecimal amount, String status,
                              String reason, Instant settledAt) {}

    @Transactional
    public void process(Envelope m) {
        int claimed = db.update("""
                INSERT INTO settlement.processed_messages(message_id,saga_id,message_type,outcome)
                VALUES (?,?,?,'RECEIVED') ON CONFLICT (message_id) DO NOTHING
                """, m.id(), m.saga(), m.type());
        if (claimed == 0) {
            log.info("sagaId={} correlationId={} messageId={} duplicate=true", m.saga(), m.correlation(), m.id());
            return;
        }
        String outcome = switch (m.type()) {
            case "SettlePayment" -> settle(m);
            case "QuerySettlement" -> report(m, find(m.saga()));
            default -> throw new IllegalArgumentException("UNEXPECTED_SETTLEMENT_COMMAND");
        };
        db.update("UPDATE settlement.processed_messages SET outcome=? WHERE message_id=?", outcome, m.id());
        log.info("sagaId={} correlationId={} messageId={} messageType={} outcome={}",
                m.saga(), m.correlation(), m.id(), m.type(), outcome);
    }

    private String settle(Envelope m) {
        String barcode = m.data().get("barcode").textValue();
        BigDecimal amount = m.data().get("amount").decimalValue().setScale(2);
        UUID id = UUID.randomUUID();
        int inserted = db.update("""
                INSERT INTO settlement.settlements(id,saga_id,barcode,amount,status)
                VALUES (?,?,?,?,'PROCESSING') ON CONFLICT (saga_id) DO NOTHING
                """, id, m.saga(), barcode, amount);
        if (inserted == 1) simulate(id, barcode);

        // Read back the stored timestamp, including PostgreSQL's precision, even on the first response.
        var saved = find(m.saga());
        if (saved == null) throw new IllegalStateException("MISSING_SETTLEMENT");
        if (!saved.barcode().equals(barcode) || saved.amount().compareTo(amount) != 0) return "CONFLICT";
        return switch (saved.status()) {
            case "SETTLED" -> {
                long delay = inserted == 1 && barcode.equals(delayBarcode) ? delayMs : 0;
                outbox.enqueueAfter(m.saga(), m.correlation(), m.id(), "PaymentSettled", "saga.results",
                        Map.of("settlementId", saved.id(), "settledAt", saved.settledAt().toString()), delay);
                yield "PaymentSettled";
            }
            case "FAILED" -> reply(m, "SettlementFailed", Map.of("reason", saved.reason()));
            case "PROCESSING" -> "PROCESSING";
            default -> throw new IllegalStateException("INVALID_SETTLEMENT_STATE");
        };
    }

    private void simulate(UUID id, String barcode) {
        boolean failed = barcode.equals(failureBarcode);
        int changed = db.update("""
                UPDATE settlement.settlements SET status=?,failure_reason=?,
                    settled_at=CASE WHEN ? THEN NULL ELSE clock_timestamp() END,updated_at=clock_timestamp()
                WHERE id=? AND status='PROCESSING'
                """, failed ? "FAILED" : "SETTLED", failed ? "SETTLEMENT_FAILED" : null, failed, id);
        if (changed != 1) throw new IllegalStateException("SETTLEMENT_CHANGED");
    }

    private Settlement find(UUID saga) {
        return db.query("""
                SELECT id,barcode,amount,status,failure_reason,settled_at
                FROM settlement.settlements WHERE saga_id=?
                """, (rs, i) -> {
            var timestamp = rs.getTimestamp("settled_at");
            return new Settlement(rs.getObject("id", UUID.class), rs.getString("barcode"),
                    rs.getBigDecimal("amount"), rs.getString("status"), rs.getString("failure_reason"),
                    timestamp == null ? null : timestamp.toInstant());
        }, saga).stream().findFirst().orElse(null);
    }

    private String report(Envelope m, Settlement saved) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("status", saved == null ? "NOT_FOUND" : saved.status());
        payload.put("settlementId", saved == null ? null : saved.id());
        payload.put("failureReason", saved == null ? null : saved.reason());
        return reply(m, "SettlementStatusReported", payload);
    }

    private String reply(Envelope m, String type, Map<String, ?> data) {
        outbox.enqueue(m.saga(), m.correlation(), m.id(), type, "saga.results", data);
        return type;
    }
}
