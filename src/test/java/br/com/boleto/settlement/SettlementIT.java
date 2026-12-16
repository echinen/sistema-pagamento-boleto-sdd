package br.com.boleto.settlement;

import br.com.boleto.infrastructure.messaging.Envelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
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

import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

@JdbcTest(properties = "settlement.failure-barcode=81880000003000012341234567890123456789012345")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({SettlementProcessor.class, SettlementOutbox.class, ObjectMapper.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class SettlementIT {
    private static final String SUCCESS = "00199166600000300001234567890123456789012345";
    private static final String FAILURE = "81880000003000012341234567890123456789012345";
    private final UUID saga = UUID.randomUUID();
    @Autowired SettlementProcessor processor;
    @Autowired ObjectMapper mapper;
    @Autowired JdbcTemplate db;
    @Autowired TransactionTemplate tx;

    @AfterEach
    void cleanup() {
        for (String table : new String[]{"outbox_events", "processed_messages", "settlements"}) {
            db.update("DELETE FROM settlement." + table + " WHERE saga_id=?", saga);
        }
    }

    private Envelope settle(String barcode, int amount) {
        return new Envelope(UUID.randomUUID(), saga, saga, UUID.randomUUID(), "SettlePayment",
                mapper.createObjectNode().put("barcode", barcode).put("amount", amount));
    }

    private Envelope query() {
        return new Envelope(UUID.randomUUID(), saga, saga, UUID.randomUUID(), "QuerySettlement", mapper.createObjectNode());
    }

    private int count(String predicate) {
        return db.queryForObject("SELECT count(*) FROM settlement." + predicate, Integer.class, saga);
    }

    private Envelope report(Envelope request) {
        processor.process(request);
        processor.process(request);
        String json = db.queryForObject("""
                SELECT payload::text FROM settlement.outbox_events WHERE saga_id=? AND payload->>'causationId'=?
                """, String.class, saga, request.id().toString());
        return Envelope.parse(mapper, saga.toString(), json, "saga.results");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void queryReadsCommittedDecisionWhileDeliveryIsPending(boolean failed) {
        String barcode = failed ? FAILURE : SUCCESS;
        processor.process(settle(barcode, 300));
        assertThat(count("outbox_events WHERE saga_id=? AND status='PENDING'")).isOne();
        var result = report(query());
        assertThat(result.type()).isEqualTo("SettlementStatusReported");
        assertThat(result.data().get("status").asText()).isEqualTo(failed ? "FAILED" : "SETTLED");
        assertThat(result.data().get("failureReason").textValue()).isEqualTo(failed ? "SETTLEMENT_FAILED" : null);
        assertThat(result.data().get("settlementId").asText()).isEqualTo(db.queryForObject(
                "SELECT id::text FROM settlement.settlements WHERE saga_id=?", String.class, saga));
        // A changed simulation rule cannot alter a committed decision.
        new SettlementProcessor(db, new SettlementOutbox(db, mapper), failed ? "" : barcode)
                .process(settle(barcode, 300));
        assertThat(count("settlements WHERE saga_id=?")).isOne();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='" +
                (failed ? "SettlementFailed" : "PaymentSettled") + "'")).isEqualTo(2);
    }

    @Test
    void unknownAndProcessingAreReadOnly() {
        var missing = report(query()).data();
        assertThat(missing.get("status").asText()).isEqualTo("NOT_FOUND");
        assertThat(missing.get("settlementId").isNull()).isTrue();
        assertThat(count("settlements WHERE saga_id=?")).isZero();
        UUID id = UUID.randomUUID();
        db.update("""
                INSERT INTO settlement.settlements(id,saga_id,barcode,amount,status) VALUES (?,?,?,300,'PROCESSING')
                """, id, saga, SUCCESS);
        var pending = report(query()).data();
        assertThat(pending.get("status").asText()).isEqualTo("PROCESSING");
        assertThat(pending.get("settlementId").asText()).isEqualTo(id.toString());
        assertThat(count("settlements WHERE saga_id=? AND status='PROCESSING' AND settled_at IS NULL")).isOne();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type<>'SettlementStatusReported'")).isZero();
    }

    @Test
    void divergentAmountsOrBarcodesCannotChangePriorResult() {
        processor.process(settle(SUCCESS, 300));
        processor.process(settle(FAILURE, 300));
        processor.process(settle(SUCCESS, 301));
        assertThat(count("settlements WHERE saga_id=? AND status='SETTLED' AND amount=300")).isOne();
        assertThat(count("processed_messages WHERE saga_id=? AND outcome='CONFLICT'")).isEqualTo(2);
        assertThat(count("outbox_events WHERE saga_id=?")).isOne();
    }

    @Test
    void concurrentCommandsShareAnImmutableDecision() throws Exception {
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            java.util.concurrent.Callable<Void> task = () -> {
                barrier.await(5, TimeUnit.SECONDS);
                processor.process(settle(SUCCESS, 300));
                return null;
            };
            var first = pool.submit(task);
            var second = pool.submit(task);
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
        }
        assertThat(count("settlements WHERE saga_id=?")).isOne();
        assertThat(count("outbox_events WHERE saga_id=?")).isEqualTo(2);
        assertThat(db.queryForObject("""
                SELECT count(DISTINCT payload->'payload') FROM settlement.outbox_events WHERE saga_id=?
                """, Integer.class, saga)).isOne();
    }

    @Test
    void rollbackDoesNotTurnTechnicalFailureIntoRejection() {
        var request = settle(SUCCESS, 300);
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            processor.process(request);
            assertThat(count("outbox_events WHERE saga_id=?")).isOne();
            db.execute("SELECT 1/0");
        })).isInstanceOf(org.springframework.dao.DataAccessException.class);
        for (String table : new String[]{"settlements", "processed_messages", "outbox_events"}) {
            assertThat(count(table + " WHERE saga_id=?")).isZero();
        }
        processor.process(request);
        assertThat(count("settlements WHERE saga_id=? AND status='SETTLED'")).isOne();
    }
}
