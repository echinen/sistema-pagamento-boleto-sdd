package br.com.boleto.payment;

import br.com.boleto.infrastructure.messaging.Envelope;

import br.com.boleto.boleto.Boleto;
import br.com.boleto.boleto.InvalidBoleto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

@Service
class PaymentProcessor {
    private static final Logger log = LoggerFactory.getLogger(PaymentProcessor.class);
    @Value("${payment.settlement-timeout-ms:10000}")
    private long settlementTimeoutMs;
    private final JdbcTemplate db;
    private final SagaStore store;
    private final OutboxPublisher outbox;

    PaymentProcessor(JdbcTemplate db, SagaStore store, OutboxPublisher outbox) {
        this.db = db;
        this.store = store;
        this.outbox = outbox;
    }

    @Transactional
    public void process(Envelope message) {
        if (message.type().equals("SettlementStatusReported") && !Boolean.TRUE.equals(db.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM payment.saga_instances WHERE id=?)", Boolean.class, message.saga()))) {
            log.warn("sagaId={} correlationId={} messageId={} reasonCode=UNKNOWN_SAGA", message.saga(), message.correlation(), message.id());
            return;
        }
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
        } else if (message.type().startsWith("Balance")) {
            applyBalance(message, saga);
        } else if (message.type().equals("PaymentSettled") || message.type().equals("SettlementFailed")
                || message.type().equals("SettlementStatusReported")) {
            applySettlement(message, saga);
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

    private void validate(Envelope m, Saga saga) {
        if (!saga.payment().equals(UUID.fromString(m.data().get("paymentId").asText()))
                || !saga.account().equals(UUID.fromString(m.data().get("accountId").asText()))
                || !saga.code().equals(m.data().get("code").asText())) {
            throw new IllegalArgumentException("COMMAND_MISMATCH");
        }
        try {
            var details = Boleto.validate(saga.code());
            outbox.enqueue(m.saga(), m.correlation(), m.id(), "PaymentValidated", "saga.results",
                    Map.of("barcode", details.barcode(), "amount", details.amount()));
        } catch (InvalidBoleto invalid) {
            outbox.enqueue(m.saga(), m.correlation(), m.id(), "PaymentRejected", "saga.results",
                    Map.of("reason", invalid.reason().name()));
        }
    }

    void apply(Envelope m, Saga saga) {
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
        finishStep(m, saga, valid, reason);
        store.history(m.saga(), "SAGA", 1, saga.status(), target, m.type(), reason);
        if (valid) {
            var amount = m.data().get("amount").decimalValue();
            db.update("UPDATE payment.payments SET barcode=?,amount=? WHERE id=?",
                    m.data().get("barcode").asText(), amount, saga.payment());
            store.step(m.saga(), 2, "RESERVAR", m.type());
            outbox.enqueue(m.saga(), m.correlation(), m.id(), "ReserveBalance", "balance.commands",
                    Map.of("accountId", saga.account(), "amount", amount));
        }
    }

    private void finishStep(Envelope m, Saga saga, boolean valid, String reason) {
        String outcome = valid ? "SUCESSO" : "FALHA";
        checkVersion(db.update("""
                UPDATE payment.saga_steps SET status=?,failure_reason=?,finished_at=clock_timestamp(),
                    started_at=coalesce(started_at,clock_timestamp()),deadline_at=NULL,recovery_required=false,
                    reconciliation_required=false,next_attempt_at=NULL
                WHERE saga_id=? AND step_number=? AND status=?
                """, outcome, reason, m.saga(), saga.step(), saga.stepStatus()));
        store.history(m.saga(), "STEP", saga.step(), saga.stepStatus(), outcome, m.type(), reason);
    }

    private void applyBalance(Envelope m, Saga saga) {
        String target = saga.balanceTarget(m.type());
        if (target.equals(saga.status())) return;
        String command = switch (saga.step()) {
            case 2 -> "ReserveBalance";
            case 4 -> "ConfirmBalance";
            case 5 -> "ReleaseBalance";
            default -> throw new IllegalStateException("UNEXPECTED_STEP");
        };
        boolean rejected = m.type().equals("BalanceRejected");
        boolean reserved = m.type().equals("BalanceReserved");
        UUID reservation = rejected ? null : UUID.fromString(m.data().get("reservationId").asText());
        // Only Payment's own command can authorize a transition. No Balance repository access.
        boolean expected = Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM payment.outbox_events o
                  JOIN payment.saga_instances s ON s.id=o.saga_id
                  WHERE o.id=? AND o.saga_id=? AND o.event_type=? AND o.payload->>'correlationId'=?
                  AND (s.current_step=2 OR (s.reservation_id=? AND o.payload->'payload'->>'reservationId'=?))
                  AND (s.current_step<>4 OR s.settlement_id IS NOT NULL))
                """, Boolean.class, m.cause(), m.saga(), command, m.correlation().toString(),
                reservation, String.valueOf(reservation)));
        if (!expected) {
            log.warn("sagaId={} correlationId={} messageId={} reasonCode=UNEXPECTED_BALANCE_RESULT", m.saga(), m.correlation(), m.id());
            return;
        }
        String reason = rejected ? m.data().get("reason").asText() : null;
        checkVersion(db.update("""
                UPDATE payment.saga_instances SET status=?,current_step=?,version=version+1,
                  reservation_id=coalesce(reservation_id,?),updated_at=clock_timestamp(),
                  failure_reason=CASE WHEN ?='COMPENSADO' THEN failure_reason ELSE ? END
                WHERE id=? AND version=? AND status=? AND current_step=?
                """, target, reserved ? 3 : saga.step(), reservation, target, reason,
                m.saga(), saga.version(), saga.status(), saga.step()));
        finishStep(m, saga, !rejected, reason);
        store.history(m.saga(), "SAGA", saga.step(), saga.status(), reserved ? "SALDO_RESERVADO" : target,
                m.type(), reason);
        if (reserved) startSettlement(m, saga);
    }

    private void startSettlement(Envelope m, Saga saga) {
        store.history(m.saga(), "SAGA", 3, "SALDO_RESERVADO", "LIQUIDACAO_ENVIADA", "SettlePayment", null);
        db.update("""
                INSERT INTO payment.saga_steps(id,saga_id,step_number,step_name,status,started_at,deadline_at)
                VALUES (?, ?, 3, 'LIQUIDAR', 'EXECUTANDO', now(), now()+?*interval '1 millisecond')
                """, UUID.randomUUID(), m.saga(), settlementTimeoutMs);
        store.history(m.saga(), "STEP", 3, null, "EXECUTANDO", "SettlePayment", null);
        var data = db.queryForMap("SELECT barcode,amount FROM payment.payments WHERE id=?", saga.payment());
        outbox.enqueue(m.saga(), m.correlation(), m.id(), "SettlePayment", "settlement.commands", data);
    }

    private void applySettlement(Envelope m, Saga saga) {
        if (!"LIQUIDACAO_ENVIADA".equals(saga.status()) || saga.step() != 3
                || !"EXECUTANDO".equals(saga.stepStatus())) {
            log.info("sagaId={} correlationId={} messageId={} step=3 reasonCode=LATE_SETTLEMENT_RESULT",
                    m.saga(), m.correlation(), m.id());
            return;
        }
        boolean report = m.type().equals("SettlementStatusReported");
        String outcome = switch (m.type()) {
            case "PaymentSettled" -> "SETTLED";
            case "SettlementFailed" -> "FAILED";
            default -> m.data().get("status").asText();
        };
        UUID id = m.data().hasNonNull("settlementId")
                ? UUID.fromString(m.data().get("settlementId").asText()) : null;
        var reservations = db.queryForList("""
                SELECT s.reservation_id FROM payment.saga_instances s
                JOIN payment.outbox_events o ON s.id=o.saga_id
                WHERE s.id=? AND o.id=? AND o.event_type=? AND o.payload->>'correlationId'=?
                  AND s.reservation_id IS NOT NULL
                  AND (s.settlement_id IS NULL OR ?::uuid IS NULL OR s.settlement_id=?)
                """, UUID.class, m.saga(), m.cause(), report ? "QuerySettlement" : "SettlePayment",
                m.correlation().toString(), id, id);
        if (reservations.isEmpty()) {
            log.warn("sagaId={} correlationId={} messageId={} reasonCode=UNEXPECTED_SETTLEMENT_RESULT", m.saga(), m.correlation(), m.id());
            return;
        }
        String target = saga.settlementTarget(outcome);
        if (target.equals(saga.status())) {
            checkVersion(db.update("""
                    UPDATE payment.saga_instances SET settlement_id=coalesce(settlement_id,?),
                      failure_reason='SETTLEMENT_OUTCOME_UNKNOWN',version=version+1,updated_at=clock_timestamp()
                    WHERE id=? AND version=? AND status='LIQUIDACAO_ENVIADA' AND current_step=3
                    """, id, m.saga(), saga.version()));
            checkVersion(db.update("""
                    UPDATE payment.saga_steps SET reconciliation_required=true,
                      failure_reason=CASE WHEN recovery_required THEN failure_reason ELSE 'SETTLEMENT_OUTCOME_UNKNOWN' END,
                      next_attempt_at=CASE WHEN NOT recovery_required AND next_attempt_at IS NULL
                        AND ?=(SELECT id FROM payment.outbox_events WHERE saga_id=? AND event_type='QuerySettlement'
                               ORDER BY created_at DESC LIMIT 1)
                        THEN clock_timestamp()+CASE WHEN attempts>=3 THEN 0 ELSE attempts END*interval '1 second'
                        ELSE next_attempt_at END
                    WHERE saga_id=? AND step_number=3 AND status='EXECUTANDO'
                    """, m.cause(), m.saga(), m.saga()));
            log.info("sagaId={} correlationId={} step=3 reasonCode=RECONCILIATION_PENDING outcome={}",
                    m.saga(), m.correlation(), outcome);
            store.history(m.saga(), "SAGA", 3, saga.status(), target, m.type(), outcome);
            return;
        }

        boolean settled = outcome.equals("SETTLED");
        int next = settled ? 4 : 5;
        String reason = settled ? null : m.data().get(report ? "failureReason" : "reason").asText();
        checkVersion(db.update("""
                UPDATE payment.saga_instances SET status=?,current_step=?,settlement_id=coalesce(settlement_id,?),
                    failure_reason=?,version=version+1,updated_at=clock_timestamp()
                WHERE id=? AND version=? AND status='LIQUIDACAO_ENVIADA' AND current_step=3
                """, target, next, id, reason, m.saga(), saga.version()));
        if (report || db.queryForObject("SELECT reconciliation_required FROM payment.saga_steps WHERE saga_id=? AND step_number=3",
                Boolean.class, m.saga())) {
            log.info("sagaId={} correlationId={} step=3 reasonCode=RECONCILIATION_RESOLVED outcome={}",
                    m.saga(), m.correlation(), outcome);
        }
        finishStep(m, saga, settled, reason);
        store.history(m.saga(), "SAGA", 3, saga.status(), target, m.type(), reason);
        store.step(m.saga(), next, settled ? "CONFIRMAR" : "LIBERAR", m.type());
        outbox.enqueue(m.saga(), m.correlation(), m.id(), settled ? "ConfirmBalance" : "ReleaseBalance",
                "balance.commands", Map.of("reservationId", reservations.getFirst()));
    }

    private void checkVersion(int rows) {
        if (rows != 1) throw new OptimisticLockingFailureException("STALE_SAGA");
    }
}
