package br.com.boleto.balance;

import br.com.boleto.infrastructure.messaging.Envelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({BalanceProcessor.class, BalanceOutbox.class, ObjectMapper.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class BalanceIT {
    @Autowired BalanceProcessor processor;
    @Autowired JdbcTemplate db;
    @Autowired TransactionTemplate tx;
    @Autowired ObjectMapper mapper;
    private final UUID account = UUID.randomUUID();
    private final UUID saga = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();

    @BeforeEach
    void setup() {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,500)", account);
    }

    @AfterEach
    void cleanup() {
        for (String table : new String[]{"outbox_events","processed_messages","reservations"}) {
            db.update("DELETE FROM balance." + table + " WHERE saga_id IN (?,?)", saga, other);
        }
        db.update("DELETE FROM balance.accounts WHERE id=?", account);
    }

    private Envelope reserve(UUID operation, UUID owner, String amount) {
        var data = mapper.createObjectNode().put("accountId", owner.toString()).put("amount", new BigDecimal(amount));
        return new Envelope(UUID.randomUUID(), operation, operation, UUID.randomUUID(), "ReserveBalance", data);
    }

    private Envelope terminal(String type, UUID operation, UUID id) {
        var data = mapper.createObjectNode().put("reservationId", id.toString());
        return new Envelope(UUID.randomUUID(), operation, operation, UUID.randomUUID(), type, data);
    }

    private UUID reservation() {
        return db.queryForObject("SELECT id FROM balance.reservations WHERE saga_id=?", UUID.class, saga);
    }

    private void balances(int available, int reserved) {
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.accounts WHERE id=? AND available_balance=? AND reserved_balance=?
                """, Integer.class, account, available, reserved)).isOne();
    }

    private int results(String type) {
        return db.queryForObject("""
                SELECT count(*) FROM balance.outbox_events WHERE saga_id IN (?,?) AND event_type=?
                """, Integer.class, saga, other, type);
    }

    @Test
    void secondSagaWaitsForAccountLockAndSeesCommittedBalance() throws Exception {
        try (var pool = Executors.newSingleThreadExecutor()) {
            var second = tx.execute(status -> {
                processor.process(reserve(saga, account, "300"));
                int blocker = db.queryForObject("SELECT pg_backend_pid()", Integer.class);
                var pending = pool.submit(() -> processor.process(reserve(other, account, "300")));
                await().atMost(Duration.ofSeconds(2)).until(() -> Boolean.TRUE.equals(db.queryForObject("""
                        SELECT EXISTS(SELECT FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid))
                          AND query LIKE '%available_balance%FOR UPDATE%')
                        """, Boolean.class, blocker)));
                return pending;
            });
            second.get(5, TimeUnit.SECONDS);
        }
        balances(200, 300);
        assertThat(results("BalanceReserved")).isOne();
        assertThat(results("BalanceRejected")).isOne();
        processor.process(terminal("ReleaseBalance", saga, reservation()));
        processor.process(reserve(other, account, "300.00"));
        balances(500, 0);
        assertThat(results("BalanceRejected")).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void terminalCommandsReplayOnceAndIgnoreConflicts(boolean confirm) {
        var first = reserve(saga, account, "300");
        processor.process(first);
        processor.process(first);
        UUID id = reservation();
        balances(200, 300);
        String type = confirm ? "ConfirmBalance" : "ReleaseBalance";
        var finish = terminal(type, saga, id);
        processor.process(finish);
        processor.process(finish);
        processor.process(terminal(type, saga, id));
        processor.process(terminal(confirm ? "ReleaseBalance" : "ConfirmBalance", saga, id));
        processor.process(terminal(type, other, id));
        processor.process(terminal(type, saga, UUID.randomUUID()));
        processor.process(reserve(saga, account, "300.00"));
        processor.process(reserve(saga, account, "301"));
        processor.process(reserve(saga, UUID.randomUUID(), "300"));
        balances(confirm ? 200 : 500, 0);
        assertThat(reservation()).isEqualTo(id);
        assertThat(results("BalanceReserved")).isEqualTo(2);
        assertThat(results("BalanceRejected")).isZero();
        assertThat(results("BalanceConfirmed")).isEqualTo(confirm ? 2 : 0);
        assertThat(results("BalanceReleased")).isEqualTo(confirm ? 0 : 2);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.processed_messages WHERE saga_id IN (?,?) AND outcome='CONFLICT'
                """, Integer.class, saga, other)).isEqualTo(5);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.outbox_events WHERE saga_id=? AND payload->'payload'->>'reservationId'=?
                """, Integer.class, saga, id.toString())).isEqualTo(4);
    }

    @Test
    void missingAccountReplaysOriginalDecision() {
        UUID absent = UUID.randomUUID();
        processor.process(reserve(saga, absent, "300"));
        processor.process(reserve(saga, absent, "300.0"));
        assertThat(results("BalanceRejected")).isEqualTo(2);
        assertThat(db.queryForList("""
                SELECT payload->'payload'->>'reason' FROM balance.outbox_events WHERE saga_id=?
                """, String.class, saga)).containsExactly("ACCOUNT_NOT_FOUND", "ACCOUNT_NOT_FOUND");
        balances(500, 0);
    }

    @Test
    void rollbackDiscardsMovementInboxAndOutboxTogether() {
        var request = reserve(saga, account, "300");
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            processor.process(request);
            balances(200, 300);
            assertThat(results("BalanceReserved")).isOne();
            db.execute("SELECT 1/0");
        })).isInstanceOf(org.springframework.dao.DataAccessException.class);
        balances(500, 0);
        assertThat(results("BalanceReserved")).isZero();
        assertThat(results("BalanceRejected")).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM balance.processed_messages WHERE saga_id=?",
                Integer.class, saga)).isZero();
        processor.process(request);
        balances(200, 300);
        assertThat(results("BalanceReserved")).isOne();
    }

    @Test
    void simultaneousEquivalentCommandsMoveMoneyOnce() throws Exception {
        race(reserve(saga, account, "300.00"), reserve(saga, account, "300"));
        balances(200, 300);
        assertThat(results("BalanceReserved")).isEqualTo(2);
        assertThat(db.queryForObject("""
                SELECT count(DISTINCT reservation_id) FROM balance.processed_messages WHERE saga_id=?
                """, Integer.class, saga)).isOne();
    }

    @Test
    void competingConfirmationAndReleaseHaveOneWinner() throws Exception {
        processor.process(reserve(saga, account, "300"));
        UUID id = reservation();
        race(terminal("ConfirmBalance", saga, id), terminal("ReleaseBalance", saga, id));
        assertThat(results("BalanceConfirmed") + results("BalanceReleased")).isOne();
        assertThat(results("BalanceRejected")).isZero();
        balances(results("BalanceConfirmed") == 1 ? 200 : 500, 0);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.processed_messages WHERE saga_id=? AND outcome='CONFLICT'
                """, Integer.class, saga)).isOne();
    }

    private void race(Envelope first, Envelope second) throws Exception {
        var barrier = new java.util.concurrent.CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                processor.process(first);
                return null;
            });
            var b = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                processor.process(second);
                return null;
            });
            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
        }
    }
}
