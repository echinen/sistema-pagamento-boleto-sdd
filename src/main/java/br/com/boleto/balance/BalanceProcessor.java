package br.com.boleto.balance;

import br.com.boleto.infrastructure.messaging.Envelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import static br.com.boleto.balance.ReservationStatus.*;

@Service
class BalanceProcessor {
    private static final Logger log = LoggerFactory.getLogger(BalanceProcessor.class);
    private final JdbcTemplate db;
    private final BalanceOutbox outbox;

    BalanceProcessor(JdbcTemplate db, BalanceOutbox outbox) {
        this.db = db;
        this.outbox = outbox;
    }

    private record Result(String type, UUID reservation, String reason) {
        static Result conflict() {
            return new Result("CONFLICT", null, "INCOMPATIBLE_COMMAND");
        }

        static Result reject(String reason) {
            return new Result("BalanceRejected", null, reason);
        }
    }

    @Transactional
    public void process(Envelope m) {
        boolean reserve = m.type().equals("ReserveBalance");
        // The partial unique index serializes even requests for different accounts under one Saga.
        boolean first = claim(m, reserve);
        if (!first && (!reserve || !claim(m, false))) {
            log.info("sagaId={} correlationId={} messageId={} duplicate=true", m.saga(), m.correlation(), m.id());
            return;
        }
        Result result = switch (m.type()) {
            case "ReserveBalance" -> first ? reserve(m) : replay(m);
            case "ConfirmBalance" -> finish(m, CONFIRMED);
            case "ReleaseBalance" -> finish(m, RELEASED);
            default -> throw new IllegalArgumentException("INVALID_COMMAND");
        };
        db.update("""
                UPDATE balance.processed_messages SET outcome=?,reservation_id=?,reason=? WHERE message_id=?
                """, result.type(), result.reservation(), result.reason(), m.id());
        log.info("sagaId={} correlationId={} messageId={} messageType={} outcome={} reasonCode={}",
                m.saga(), m.correlation(), m.id(), m.type(), result.type(), result.reason());
        if (result.type().equals("CONFLICT")) return;
        outbox.enqueue(m.saga(), m.correlation(), m.id(), result.type(), "saga.results",
                result.reservation() == null ? Map.of("reason", result.reason())
                        : Map.of("reservationId", result.reservation()));
    }

    private boolean claim(Envelope m, boolean original) {
        return db.update("""
                INSERT INTO balance.processed_messages(message_id,saga_id,message_type,request,original_request)
                VALUES (?,?,?,?::jsonb,?) ON CONFLICT DO NOTHING
                """, m.id(), m.saga(), m.type(), m.data().toString(), original) == 1;
    }

    private Result replay(Envelope m) {
        return db.queryForObject("""
                SELECT (request->>'accountId')::uuid=? AND (request->>'amount')::numeric=?,
                       outcome,reservation_id,reason FROM balance.processed_messages
                WHERE saga_id=? AND original_request AND message_type='ReserveBalance'
                """, (rs, i) -> rs.getBoolean(1)
                ? new Result(rs.getString(2), rs.getObject(3, UUID.class), rs.getString(4))
                : Result.conflict(), UUID.fromString(m.data().get("accountId").asText()),
                m.data().get("amount").decimalValue(), m.saga());
    }

    private Result reserve(Envelope m) {
        UUID account = UUID.fromString(m.data().get("accountId").asText());
        BigDecimal amount = m.data().get("amount").decimalValue().setScale(2);
        if (amount.signum() <= 0) throw new IllegalArgumentException("INVALID_AMOUNT");
        var balances = db.queryForList("""
                SELECT available_balance FROM balance.accounts WHERE id=? FOR UPDATE
                """, BigDecimal.class, account);
        if (balances.isEmpty()) return Result.reject("ACCOUNT_NOT_FOUND");
        if (balances.getFirst().compareTo(amount) < 0) return Result.reject("INSUFFICIENT_BALANCE");

        UUID id = UUID.randomUUID();
        db.update("""
                INSERT INTO balance.reservations(id,saga_id,account_id,amount,status) VALUES (?,?,?,?,'RESERVED')
                """, id, m.saga(), account, amount);
        move(account, amount.negate(), amount);
        return new Result("BalanceReserved", id, null);
    }

    private Result finish(Envelope m, ReservationStatus target) {
        UUID id = UUID.fromString(m.data().get("reservationId").asText());
        var accounts = db.queryForList("""
                SELECT a.id FROM balance.accounts a JOIN balance.reservations r ON r.account_id=a.id
                WHERE r.id=? AND r.saga_id=? FOR UPDATE OF a
                """, UUID.class, id, m.saga());
        if (accounts.isEmpty()) return Result.conflict();

        // Read the state in a fresh statement after obtaining the account lock.
        record Reservation(ReservationStatus status, BigDecimal amount) {}
        var reservation = db.queryForObject("SELECT status,amount FROM balance.reservations WHERE id=?",
                (rs, i) -> new Reservation(valueOf(rs.getString(1)), rs.getBigDecimal(2)), id);
        var decision = reservation.status().decide(target);
        if (decision == Decision.CONFLICT) return Result.conflict();
        if (decision == Decision.APPLY) {
            int changed = db.update("""
                    UPDATE balance.reservations SET status=?,updated_at=clock_timestamp()
                    WHERE id=? AND status='RESERVED'
                    """, target.name(), id);
            if (changed != 1) throw new IllegalStateException("RESERVATION_CHANGED");
            move(accounts.getFirst(), target == RELEASED ? reservation.amount() : BigDecimal.ZERO,
                    reservation.amount().negate());
        }
        return new Result(target == RELEASED ? "BalanceReleased" : "BalanceConfirmed", id, null);
    }

    private void move(UUID account, BigDecimal available, BigDecimal reserved) {
        int changed = db.update("""
                UPDATE balance.accounts SET available_balance=available_balance+?,
                    reserved_balance=reserved_balance+?,updated_at=clock_timestamp() WHERE id=?
                """, available, reserved, account);
        if (changed != 1) throw new IllegalStateException("ACCOUNT_CHANGED");
    }
}
