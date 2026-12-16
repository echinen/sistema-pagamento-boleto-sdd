package br.com.boleto.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Map;
import java.util.UUID;

@Component
class SettlementReconciliationScheduler {
    private static final Logger log = LoggerFactory.getLogger(SettlementReconciliationScheduler.class);
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final SagaStore store;
    private final OutboxPublisher outbox;
    private final long queryTimeoutMs;

    SettlementReconciliationScheduler(JdbcTemplate db, TransactionTemplate tx, SagaStore store,
                                      OutboxPublisher outbox, @Value("${payment.query-timeout-ms:5000}") long queryTimeoutMs) {
        this.db = db;
        this.tx = tx;
        this.store = store;
        this.outbox = outbox;
        this.queryTimeoutMs = queryTimeoutMs;
    }

    record Due(UUID saga, long version, int attempts, boolean retryReady, UUID cause, UUID correlation) {}

    @Scheduled(fixedDelayString = "${payment.reconciliation-poll-ms:1000}")
    void poll() {
        var due = db.query("""
                SELECT s.id,s.version,t.attempts,t.next_attempt_at IS NOT NULL,o.id,o.payload->>'correlationId'
                FROM payment.saga_instances s JOIN payment.saga_steps t ON t.saga_id=s.id AND t.step_number=3
                JOIN payment.outbox_events o ON o.saga_id=s.id AND o.event_type='SettlePayment'
                WHERE s.status='LIQUIDACAO_ENVIADA' AND s.current_step=3 AND t.status='EXECUTANDO'
                  AND (NOT t.recovery_required OR (t.attempts=0 AND t.failure_reason='OUTBOX_SUSPENDED'))
                  AND coalesce(t.next_attempt_at,t.deadline_at)<=now()
                  AND NOT EXISTS (SELECT FROM payment.outbox_events q WHERE q.saga_id=s.id
                      AND q.event_type='QuerySettlement' AND q.status IN ('PENDING','SUSPENDED'))
                ORDER BY coalesce(t.next_attempt_at,t.deadline_at) LIMIT 25
                """, (rs,i) -> new Due(rs.getObject(1, UUID.class), rs.getLong(2), rs.getInt(3),
                rs.getBoolean(4), rs.getObject(5, UUID.class), UUID.fromString(rs.getString(6))));
        for (var step : due) {
            try {
                tx.executeWithoutResult(ignored -> reconcile(step));
            } catch (RuntimeException failure) {
                log.warn("sagaId={} correlationId={} step=3 reasonCode=RECONCILIATION_ERROR error={}",
                        step.saga(), step.correlation(), failure.getClass().getSimpleName());
            }
        }
    }

    void reconcile(Due step) {
        // The result consumer competes for this same version. A stale poll has no effects.
        int updated = db.update("""
                UPDATE payment.saga_instances SET version=version+1,updated_at=clock_timestamp(),
                    failure_reason='SETTLEMENT_OUTCOME_UNKNOWN'
                WHERE id=? AND version=? AND current_step=3 AND status='LIQUIDACAO_ENVIADA'
                """, step.saga(), step.version());
        if (updated == 0) return;
        if (step.attempts() >= 3) {
            db.update("""
                    UPDATE payment.saga_steps SET recovery_required=true,reconciliation_required=true,
                        failure_reason='RECONCILIATION_RETRY_EXHAUSTED',deadline_at=NULL,next_attempt_at=NULL
                    WHERE saga_id=? AND step_number=3
                    """, step.saga());
            record(step, "RECONCILIATION_RETRY_EXHAUSTED", step.attempts());
            return;
        }
        if (step.attempts() > 0 && !step.retryReady()) {
            db.update("""
                    UPDATE payment.saga_steps SET next_attempt_at=clock_timestamp()+attempts*interval '1 second'
                    WHERE saga_id=? AND step_number=3
                    """, step.saga());
            record(step, "QUERY_TIMEOUT", step.attempts());
            return;
        }
        if (step.attempts() == 0) record(step, "SETTLEMENT_TIMEOUT", 0);
        db.update("""
                UPDATE payment.saga_steps SET attempts=attempts+1, reconciliation_required=true,
                    recovery_required=false, failure_reason='SETTLEMENT_OUTCOME_UNKNOWN',next_attempt_at=NULL,
                    deadline_at=clock_timestamp()+?*interval '1 millisecond'
                WHERE saga_id=? AND step_number=3
                """, queryTimeoutMs, step.saga());
        outbox.enqueue(step.saga(), step.correlation(), step.cause(), "QuerySettlement", "settlement.commands", Map.of());
        record(step, "RECONCILIATION_REQUESTED", step.attempts()+1);
    }

    private void record(Due step, String reason, int attempt) {
        store.history(step.saga(), "SAGA", 3, "LIQUIDACAO_ENVIADA", "LIQUIDACAO_ENVIADA",
                "Reconciliation", reason);
        log.info("sagaId={} correlationId={} step=3 attempt={} reasonCode={}",
                step.saga(), step.correlation(), attempt, reason);
    }
}
