package br.com.boleto.payment;

import br.com.boleto.boleto.Boleto;
import br.com.boleto.boleto.InvalidBoleto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

@Service
class PaymentProcessor {
    private static final Logger log = LoggerFactory.getLogger(PaymentProcessor.class);
    private final JdbcTemplate db;
    private final SagaStore store;

    PaymentProcessor(JdbcTemplate db, SagaStore store) {
        this.db = db;
        this.store = store;
    }

    @Transactional
    public void process(PaymentMessage message) {
        int inserted = db.update("""
                INSERT INTO payment.processed_messages(message_id,saga_id,message_type)
                VALUES (?,?,?) ON CONFLICT (message_id) DO NOTHING
                """, message.id(), message.saga(), message.type());
        log.info("sagaId={} correlationId={} messageId={} messageType={} duplicate={}",
                message.saga(), message.correlation(), message.id(), message.type(), inserted == 0);
        if (inserted == 0) return;
        var saga = load(message.saga());
        if ("ValidatePayment".equals(message.type())) {
            validate(message, saga);
        } else if (saga.awaitingValidation()) {
            apply(message, saga);
        }
    }

    Saga load(UUID id) {
        return db.queryForObject("""
                SELECT p.id,p.account_id,p.normalized_code,s.status,s.current_step,t.status,s.version
                FROM payment.saga_instances s JOIN payment.payments p ON p.id=s.payment_id
                JOIN payment.saga_steps t ON t.saga_id=s.id AND t.step_number=s.current_step
                WHERE s.id=?
                """, (rs, i) -> new Saga(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                rs.getString(3), rs.getString(4), rs.getInt(5), rs.getString(6), rs.getLong(7)), id);
    }

    private void validate(PaymentMessage m, Saga saga) {
        if (!saga.payment().equals(UUID.fromString(m.data().get("paymentId").asText()))
                || !saga.account().equals(UUID.fromString(m.data().get("accountId").asText()))
                || !saga.code().equals(m.data().get("code").asText())) {
            throw new IllegalArgumentException("COMMAND_MISMATCH");
        }
        try {
            var details = Boleto.validate(saga.code());
            store.enqueue(m.saga(), m.correlation(), m.id(), "PaymentValidated", "saga.results",
                    Map.of("barcode", details.barcode(), "amount", details.amount()));
        } catch (InvalidBoleto invalid) {
            store.enqueue(m.saga(), m.correlation(), m.id(), "PaymentRejected", "saga.results",
                    Map.of("reason", invalid.reason().name()));
        }
    }

    void apply(PaymentMessage m, Saga saga) {
        String target = saga.transition(m.type());
        if (target.equals(saga.status())) return;
        // Payment owns both ends of validation. Only accept the durable result of this Saga.
        boolean known = Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM payment.outbox_events WHERE id=? AND saga_id=?
                  AND event_type=? AND payload->>'correlationId'=? AND payload->>'causationId'=?
                  AND payload->'payload'=?::jsonb)
                """, Boolean.class, m.id(), m.saga(), m.type(), m.correlation().toString(),
                String.valueOf(m.cause()), m.data().toString()));
        if (!known) throw new IllegalArgumentException("RESULT_MISMATCH");

        boolean valid = target.equals("VALIDADO");
        String reason = valid ? null : m.data().get("reason").asText();
        checkVersion(db.update("""
                UPDATE payment.saga_instances SET status=?,current_step=?,failure_reason=?,
                    version=version+1,updated_at=clock_timestamp()
                WHERE id=? AND version=? AND status='RECEBIDO' AND current_step=1
                """, target, valid ? 2 : 1, reason, m.saga(), saga.version()));
        String outcome = valid ? "SUCESSO" : "FALHA";
        checkVersion(db.update("""
                UPDATE payment.saga_steps SET status=?,failure_reason=?,finished_at=clock_timestamp(),
                    started_at=coalesce(started_at,clock_timestamp()),deadline_at=NULL,recovery_required=false
                WHERE saga_id=? AND step_number=1 AND status=?
                """, outcome, reason, m.saga(), saga.stepStatus()));
        store.history(m.saga(), "STEP", 1, saga.stepStatus(), outcome, m.type(), reason);
        store.history(m.saga(), "SAGA", 1, saga.status(), target, m.type(), reason);
        if (valid) {
            var amount = m.data().get("amount").decimalValue();
            db.update("UPDATE payment.payments SET barcode=?,amount=? WHERE id=?",
                    m.data().get("barcode").asText(), amount, saga.payment());
            store.step(m.saga(), 2, "RESERVAR", m.type());
            store.enqueue(m.saga(), m.correlation(), m.id(), "ReserveBalance", "balance.commands",
                    Map.of("accountId", saga.account(), "amount", amount));
        }
    }

    private void checkVersion(int rows) {
        if (rows != 1) throw new OptimisticLockingFailureException("STALE_SAGA");
    }
}
