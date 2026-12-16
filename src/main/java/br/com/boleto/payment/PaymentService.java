package br.com.boleto.payment;

import br.com.boleto.boleto.Boleto;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class PaymentService {
    public record Summary(UUID sagaId, String status, Instant createdAt) {}
    public record Submission(boolean created, Summary summary) {}
    public record Step(String step, String status, String failureReason) {}
    public record Status(UUID sagaId, String status, BigDecimal valor, int currentStep,
                         String failureReason, List<Step> steps, boolean recoveryRequired) {}
    public static class Conflict extends RuntimeException {}

    private final JdbcTemplate db;
    private final SagaStore store;
    private final OutboxPublisher outbox;

    PaymentService(JdbcTemplate db, SagaStore store, OutboxPublisher outbox) {
        this.db = db;
        this.store = store;
        this.outbox = outbox;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Submission submit(String key, UUID account, String raw) {
        String code = Boleto.normalize(raw);
        String hash = hash(account, code);
        UUID payment = UUID.randomUUID();
        int inserted = db.update("""
                INSERT INTO payment.payments(id,account_id,normalized_code,idempotency_key,request_hash)
                VALUES (?,?,?,?,?) ON CONFLICT (idempotency_key) DO NOTHING
                """, payment, account, code, key, hash);
        if (inserted == 0) {
            // A new statement sees the winner's commit under READ COMMITTED.
            return db.queryForObject("""
                    SELECT s.id,s.status,s.created_at,p.request_hash FROM payment.payments p
                    JOIN payment.saga_instances s ON s.payment_id=p.id WHERE p.idempotency_key=?
                    """, (rs, i) -> {
                if (!hash.equals(rs.getString("request_hash"))) throw new Conflict();
                return new Submission(false, new Summary(rs.getObject("id", UUID.class),
                        rs.getString("status"), rs.getTimestamp("created_at").toInstant()));
            }, key);
        }
        UUID saga = UUID.randomUUID();
        Instant created = db.queryForObject("""
                INSERT INTO payment.saga_instances(id,payment_id,status,current_step)
                VALUES (?,?,'RECEBIDO',1) RETURNING created_at
                """, (rs, i) -> rs.getTimestamp(1).toInstant(), saga, payment);
        store.history(saga, "SAGA", 1, null, "RECEBIDO", "PaymentRequested", null);
        store.step(saga, 1, "VALIDAR", "PaymentRequested");
        outbox.enqueue(saga, saga, null, "ValidatePayment", "payment.commands",
                Map.of("paymentId", payment, "accountId", account, "code", code));
        return new Submission(true, new Summary(saga, "RECEBIDO", created));
    }

    static String hash(UUID account, String code) {
        try {
            byte[] bytes = (account + ":" + code).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Status find(UUID saga) {
        var steps = db.query("""
                SELECT step_name,status,failure_reason FROM payment.saga_steps
                WHERE saga_id=? ORDER BY step_number
                """, (rs, i) -> new Step(rs.getString(1), rs.getString(2), rs.getString(3)), saga);
        return db.queryForObject("""
                SELECT s.status,p.amount,s.current_step,s.failure_reason,t.recovery_required
                FROM payment.saga_instances s JOIN payment.payments p ON p.id=s.payment_id
                JOIN payment.saga_steps t ON t.saga_id=s.id AND t.step_number=s.current_step
                WHERE s.id=?
                """, (rs, i) -> new Status(saga, rs.getString(1), rs.getBigDecimal(2), rs.getInt(3),
                rs.getString(4), steps, rs.getBoolean(5)), saga);
    }
}
