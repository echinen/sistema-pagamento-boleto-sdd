package br.com.boleto.payment;

import br.com.boleto.infrastructure.messaging.Envelope;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {"settlement.failure-barcode=81880000003000012341234567890123456789012345",
        "settlement.delay-response-barcode=81610000003000012341234567890123456789012345",
        "settlement.response-delay-ms=8000", "payment.settlement-timeout-ms=3000",
        "payment.reconciliation-poll-ms=100"})
@AutoConfigureMockMvc
class PaymentIT {
    private static final String LINE = "00191234546789012345767890123457916660000030000";
    private static final String BARCODE = "00199166600000300001234567890123456789012345";
    private static final String INVALID = "00191234556789012345767890123457916660000030000";
    private final UUID account = UUID.randomUUID();
    private final String key = UUID.randomUUID().toString();

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;
    @Autowired JdbcTemplate db;
    @Autowired PaymentService payments;
    @Autowired PaymentProcessor processor;
    @Autowired TransactionTemplate tx;
    @Autowired KafkaTemplate<String, String> kafka;

    private MvcResult submit(String code) throws Exception {
        return mvc.perform(post("/pagamentos").header("Idempotency-Key", key).contentType("application/json")
                .content("{\"contaId\":\"" + account.toString().toUpperCase() + "\",\"codigo\":\"" + code + "\"}"))
                .andReturn();
    }

    private UUID id(MvcResult result) throws Exception {
        return UUID.fromString(mapper.readTree(result.getResponse().getContentAsString()).get("sagaId").asText());
    }

    private int count(String sql, Object... args) {
        return db.queryForObject("SELECT count(*) FROM payment." + sql, Integer.class, args);
    }

    private String envelope(UUID saga, String type) {
        return db.queryForObject("""
                SELECT payload::text FROM payment.outbox_events WHERE saga_id=? AND event_type=?
                """, String.class, saga, type);
    }

    @Test
    void concurrentPostCreatesOnlyOneSagaAndPublishesOneReservation() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,1000)", account);
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var one = pool.submit(() -> { barrier.await(5, TimeUnit.SECONDS); return submit(LINE); });
            var two = pool.submit(() -> { barrier.await(5, TimeUnit.SECONDS); return submit(" " + LINE + ".-"); });
            var a = one.get(10, TimeUnit.SECONDS);
            var b = two.get(10, TimeUnit.SECONDS);
            assertThat(java.util.List.of(a.getResponse().getStatus(), b.getResponse().getStatus())).containsExactlyInAnyOrder(202, 200);
            UUID saga = id(a);
            assertThat(id(b)).isEqualTo(saga);
            for (var result : new MvcResult[]{a,b}) {
                assertThat(result.getResponse().getHeader("Location")).isEqualTo("/pagamentos/" + saga);
            }
            assertThat(count("payments WHERE idempotency_key=? AND normalized_code=?", key, LINE)).isOne();
            assertThat(count("saga_instances s JOIN payment.payments p ON s.payment_id=p.id WHERE p.idempotency_key=?", key)).isOne();
            assertThat(submit(BARCODE).getResponse().getStatus()).isEqualTo(409);
            await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                assertThat(count("outbox_events WHERE saga_id=? AND status='PUBLISHED'", saga)).isEqualTo(5);
                mvc.perform(get("/pagamentos/" + saga)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.status").value("CONCLUIDO"))
                        .andExpect(jsonPath("$.currentStep").value(4))
                        .andExpect(jsonPath("$.valor").value(300))
                        .andExpect(jsonPath("$.steps[0].status").value("SUCESSO"))
                        .andExpect(jsonPath("$.steps[1].step").value("RESERVAR"))
                        .andExpect(jsonPath("$.steps[1].status").value("SUCESSO"))
                        .andExpect(jsonPath("$.steps[2].step").value("LIQUIDAR"))
                        .andExpect(jsonPath("$.steps[2].status").value("SUCESSO"))
                        .andExpect(jsonPath("$.steps[3].step").value("CONFIRMAR"))
                        .andExpect(jsonPath("$.steps[3].status").value("SUCESSO"))
                        .andExpect(jsonPath("$.steps.length()").value(4))
                        .andExpect(jsonPath("$.recoveryRequired").value(false));
            });
            assertThat(count("payments WHERE idempotency_key=? AND barcode=? AND amount=300", key, BARCODE)).isOne();
            assertThat(count("processed_messages WHERE saga_id=?", saga)).isEqualTo(5);
            assertThat(count("saga_transitions WHERE saga_id=? AND category='SAGA'", saga)).isEqualTo(6);
            assertThat(db.queryForList("""
                    SELECT new_status FROM payment.saga_transitions
                    WHERE saga_id=? AND category='SAGA' ORDER BY id
                    """, String.class, saga)).containsExactly("RECEBIDO", "VALIDADO", "SALDO_RESERVADO", "LIQUIDACAO_ENVIADA",
                    "LIQUIDADO", "CONCLUIDO");
            assertThat(count("saga_instances WHERE id=? AND reservation_id IS NOT NULL AND settlement_id IS NOT NULL", saga)).isOne();
            assertFinancialResult(saga, "SETTLED", "CONFIRMED", 700);
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='ConfirmBalance'", saga)).isOne();
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReleaseBalance'", saga)).isZero();
            var settle = mapper.readTree(envelope(saga, "SettlePayment"));
            assertThat(settle.path("payload").path("barcode").asText()).isEqualTo(BARCODE);
            assertThat(settle.path("payload").path("amount").decimalValue()).isEqualByComparingTo("300");
            var command = mapper.readTree(envelope(saga, "ValidatePayment"));
            var result = mapper.readTree(envelope(saga, "PaymentValidated"));
            var reserve = mapper.readTree(envelope(saga, "ReserveBalance"));
            assertThat(command.path("payload").path("code").asText()).isEqualTo(LINE);
            assertThat(command.get("causationId").isNull()).isTrue();
            assertThat(result.get("causationId")).isEqualTo(command.get("messageId"));
            assertThat(reserve.get("causationId")).isEqualTo(result.get("messageId"));
            assertThat(reserve.path("correlationId").asText()).isEqualTo(saga.toString());
            assertThat(reserve.path("payload").path("accountId").asText()).isEqualTo(account.toString());
            assertThat(reserve.path("payload").path("amount").decimalValue()).isEqualByComparingTo("300");
            assertThat(mapper.readTree(submit(LINE).getResponse().getContentAsString()).path("status").asText())
                    .isEqualTo("CONCLUIDO");
            replay(saga, (ObjectNode) command, (ObjectNode) result);
        }
    }

    private void replay(UUID saga, ObjectNode command, ObjectNode result) throws Exception {
        // Same partition: a second logical command acts as a processing barrier for the duplicate.
        send("payment.commands", saga, command);
        send("saga.results", saga, result);
        command.put("messageId", UUID.randomUUID().toString());
        send("payment.commands", saga, command);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(count("processed_messages WHERE saga_id=?", saga)).isEqualTo(7));
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='PaymentValidated'", saga)).isEqualTo(2);
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReserveBalance'", saga)).isOne();
        assertThat(count("saga_instances WHERE id=? AND version=4 AND status='CONCLUIDO'", saga)).isOne();
    }

    private void send(String topic, UUID saga, ObjectNode message) throws Exception {
        kafka.send(topic, saga.toString(), message.toString()).get(10, TimeUnit.SECONDS);
    }

    @Test
    void invalidDigitIsRejectedAsynchronously() throws Exception {
        var response = submit(INVALID);
        assertThat(response.getResponse().getStatus()).isEqualTo(202);
        assertThat(mapper.readTree(response.getResponse().getContentAsString()).get("status").asText()).isEqualTo("RECEBIDO");
        UUID saga = id(response);
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("REJEITADO"));
        mvc.perform(get("/pagamentos/" + saga)).andExpect(status().isOk())
                .andExpect(jsonPath("$.failureReason").value("INVALID_CHECK_DIGIT"))
                .andExpect(jsonPath("$.steps[0].status").value("FALHA"))
                .andExpect(jsonPath("$.steps.length()").value(1));
        assertThat(payments.find(saga).valor()).isNull();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReserveBalance'", saga)).isZero();
    }

    @Test
    void invalidInputNeverCreatesAnOperation() throws Exception {
        assertThat(submit("123").getResponse().getStatus()).isEqualTo(400);
        String json = "{\"codigo\":\"" + LINE + "\",\"contaId\":\"" + account + "\"}";
        mvc.perform(post("/pagamentos").contentType("application/json").content(json))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/pagamentos").header("Idempotency-Key", key).contentType("application/json")
                .content(json.replace("}", ",\"valor\":1}"))).andExpect(status().isBadRequest());
        assertThat(count("payments WHERE idempotency_key=?", key)).isZero();
        mvc.perform(get("/pagamentos/bad")).andExpect(status().isBadRequest());
        mvc.perform(get("/pagamentos/" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    void staleVersionRollsBackInboxAndAllEffects() {
        tx.executeWithoutResult(transaction -> {
            UUID saga = payments.submit(key, account, LINE).summary().sagaId();
            var command = Envelope.parse(mapper, saga.toString(), envelope(saga,"ValidatePayment"),"payment.commands");
            processor.process(command);
            var result = Envelope.parse(mapper, saga.toString(), envelope(saga,"PaymentValidated"),"saga.results");
            var stale = processor.load(saga);
            db.update("UPDATE payment.saga_instances SET version=version+1 WHERE id=?", saga);
            assertThatThrownBy(() -> processor.apply(result, stale)).isInstanceOf(OptimisticLockingFailureException.class);
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReserveBalance'", saga)).isZero();
            transaction.setRollbackOnly();
        });
        assertThat(count("payments WHERE idempotency_key=?", key)).isZero();
    }

    @Autowired OutboxPublisher publisher;

    @Test
    void suspendsAfterThreeFailedAttemptsWithoutChangingBusinessState() {
        tx.executeWithoutResult(transaction -> {
            UUID saga = payments.submit(key, account, LINE).summary().sagaId();
            String original = envelope(saga, "ValidatePayment");
            UUID message = Envelope.parse(mapper, saga.toString(), original, "payment.commands").id();
            for (int attempt = 0; attempt < 3; attempt++) {
                var event = new OutboxPublisher.Event(message, saga, saga.toString(), "ValidatePayment", "payment.commands", original, attempt);
                publisher.record(event, false);
                assertThat(envelope(saga, "ValidatePayment")).isEqualTo(original);
                if (attempt < 2) {
                    assertThat(count("""
                            outbox_events WHERE id=? AND status='PENDING'
                            AND next_attempt_at=now()+attempts*interval '1 second'
                            """, message)).isOne();
                }
            }
            assertThat(count("outbox_events WHERE id=? AND attempts=3 AND status='SUSPENDED'", message)).isOne();
            assertThat(payments.find(saga).recoveryRequired()).isTrue();
            assertThat(payments.find(saga).status()).isEqualTo("RECEBIDO");
            transaction.setRollbackOnly();
        });
    }

    @Test
    void lateAckCannotRegressCompletedValidation() {
        tx.executeWithoutResult(transaction -> {
            UUID saga = payments.submit(key, account, LINE).summary().sagaId();
            String raw = envelope(saga, "ValidatePayment");
            var command = Envelope.parse(mapper, saga.toString(), raw, "payment.commands");
            processor.process(command);
            var result = Envelope.parse(mapper, saga.toString(), envelope(saga, "PaymentValidated"), "saga.results");
            processor.process(result);
            publisher.record(new OutboxPublisher.Event(command.id(), saga, command.correlation().toString(), command.type(), "payment.commands", raw, 0), true);
            assertThat(payments.find(saga).steps().getFirst().status()).isEqualTo("SUCESSO");
            assertThat(count("saga_transitions WHERE saga_id=? AND new_status='EXECUTANDO'", saga)).isZero();
            transaction.setRollbackOnly();
        });
    }

    @Test
    void failingCommandDoesNotCommitInbox() {
        UUID saga = payments.submit(key, account, INVALID).summary().sagaId();
        var original = Envelope.parse(mapper, saga.toString(), envelope(saga, "ValidatePayment"), "payment.commands");
        var changed = ((ObjectNode) original.data()).deepCopy().put("code", LINE);
        var mismatch = new Envelope(UUID.randomUUID(), saga, saga, null, "ValidatePayment", changed);
        assertThatThrownBy(() -> processor.process(mismatch)).hasMessage("COMMAND_MISMATCH");
        assertThat(count("processed_messages WHERE message_id=?", mismatch.id())).isZero();
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("REJEITADO"));
    }

    @Test
    void sameKeyDifferentAccountConflicts() {
        UUID saga = payments.submit(key, account, INVALID).summary().sagaId();
        assertThatThrownBy(() -> payments.submit(key, UUID.randomUUID(), INVALID))
                .isInstanceOf(PaymentService.Conflict.class);
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("REJEITADO"));
        assertThat(payments.submit(key, account, INVALID).summary().status()).isEqualTo("REJEITADO");
    }

    @Test
    void insufficientFundsRejectsAtStepTwoWithoutSettlement() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,299.99)", account);
        UUID saga = id(submit(LINE));
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("REJEITADO"));
        mvc.perform(get("/pagamentos/" + saga)).andExpect(status().isOk())
                .andExpect(jsonPath("$.currentStep").value(2))
                .andExpect(jsonPath("$.failureReason").value("INSUFFICIENT_BALANCE"))
                .andExpect(jsonPath("$.steps[1].status").value("FALHA"));
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='SettlePayment'", saga)).isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM balance.reservations WHERE saga_id=?", Integer.class, saga)).isZero();
    }

    @Test
    void kafkaRedeliveryAndNewCommandIdKeepOneReservation() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,300)", account);
        UUID saga = id(submit(LINE));
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("CONCLUIDO"));
        var command = (ObjectNode) mapper.readTree(envelope(saga, "ReserveBalance"));
        send("balance.commands", saga, command);
        UUID retry = UUID.randomUUID();
        command.put("messageId", retry.toString());
        send("balance.commands", saga, command);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(count("processed_messages WHERE saga_id=? AND message_type='BalanceReserved'", saga)).isEqualTo(2));
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.outbox_events WHERE saga_id=? AND event_type='BalanceReserved'
                """, Integer.class, saga)).isEqualTo(2);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.outbox_events o JOIN balance.reservations r USING (saga_id)
                WHERE o.saga_id=? AND payload->>'causationId'=? AND payload->>'correlationId'=?
                    AND payload->'payload'->>'reservationId'=r.id::text
                """, Integer.class, saga, retry.toString(), saga.toString())).isOne();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='SettlePayment'", saga)).isOne();
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.accounts WHERE id=? AND available_balance=0 AND reserved_balance=0
                """, Integer.class, account)).isOne();
    }

    private void assertFinancialResult(UUID saga, String result, String reservation, int available) {
        assertThat(db.queryForObject("""
                SELECT count(*) FROM settlement.settlements WHERE saga_id=? AND status=? AND amount=300
                """, Integer.class, saga, result)).isOne();
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.reservations WHERE saga_id=? AND status=? AND amount=300
                """, Integer.class, saga, reservation)).isOne();
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.accounts WHERE id=? AND available_balance=? AND reserved_balance=0
                """, Integer.class, account, available)).isOne();
    }

    @Test
    void definitiveFailureCompensatesOnceAndPreservesReason() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,1000)", account);
        var response = submit("81880000003000012341234567890123456789012345");
        assertThat(response.getResponse().getStatus()).isEqualTo(202);
        UUID saga = id(response);
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("COMPENSADO"));
        mvc.perform(get("/pagamentos/" + saga)).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPENSADO"))
                .andExpect(jsonPath("$.failureReason").value("SETTLEMENT_FAILED"))
                .andExpect(jsonPath("$.currentStep").value(5))
                .andExpect(jsonPath("$.steps[1].status").value("SUCESSO"))
                .andExpect(jsonPath("$.steps[2].status").value("FALHA"))
                .andExpect(jsonPath("$.steps[3].step").value("LIBERAR"))
                .andExpect(jsonPath("$.steps[3].status").value("SUCESSO"))
                .andExpect(jsonPath("$.steps.length()").value(4));
        assertThat(db.queryForList("""
                SELECT new_status FROM payment.saga_transitions WHERE saga_id=? AND category='SAGA' ORDER BY id
                """, String.class, saga)).containsExactly("RECEBIDO", "VALIDADO", "SALDO_RESERVADO",
                "LIQUIDACAO_ENVIADA", "COMPENSANDO", "COMPENSADO");
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ConfirmBalance'", saga)).isZero();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReleaseBalance'", saga)).isOne();
        assertFinancialResult(saga, "FAILED", "RELEASED", 1000);
        replaySettlement(saga, "SettlementFailed");
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReleaseBalance'", saga)).isOne();
        assertFinancialResult(saga, "FAILED", "RELEASED", 1000);
    }

    @Test
    void repeatedSettlementAndQueryNeverDebitTwice() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,1000)", account);
        UUID saga = id(submit(LINE));
        await().atMost(Duration.ofSeconds(35)).until(() -> payments.find(saga).status().equals("CONCLUIDO"));
        replaySettlement(saga, "PaymentSettled");
        var query = (ObjectNode) mapper.readTree(envelope(saga, "SettlePayment"));
        query.put("messageId", UUID.randomUUID().toString()).put("messageType", "QuerySettlement");
        query.putObject("payload");
        send("settlement.commands", saga, query);
        await().atMost(Duration.ofSeconds(15)).until(() ->
                count("processed_messages WHERE saga_id=? AND message_type='SettlementStatusReported'", saga) == 1);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM settlement.outbox_events WHERE saga_id=? AND event_type='SettlementStatusReported'
                    AND payload->'payload'->>'status'='SETTLED' AND payload->>'causationId'=?
                """, Integer.class, saga, query.get("messageId").asText())).isOne();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ConfirmBalance'", saga)).isOne();
        assertFinancialResult(saga, "SETTLED", "CONFIRMED", 700);
    }

    private void replaySettlement(UUID saga, String event) throws Exception {
        var command = (ObjectNode) mapper.readTree(envelope(saga, "SettlePayment"));
        send("settlement.commands", saga, command);
        command.put("messageId", UUID.randomUUID().toString());
        send("settlement.commands", saga, command);
        await().atMost(Duration.ofSeconds(15)).until(() ->
                count("processed_messages WHERE saga_id=? AND message_type=?", saga, event) == 2);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM settlement.outbox_events WHERE saga_id=? AND event_type=?
                """, Integer.class, saga, event)).isEqualTo(2);
        assertThat(db.queryForObject("""
                SELECT count(DISTINCT payload->'payload') FROM settlement.outbox_events WHERE saga_id=? AND event_type=?
                """, Integer.class, saga, event)).isOne();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void queryResultsRequireEvidenceBeforeActingOnTheReservation(boolean success) {
        // Transaction-scoped fixtures isolate the orchestrator from the automatic Kafka delivery.
        tx.executeWithoutResult(transaction -> {
            UUID saga = payments.submit(key, account, LINE).summary().sagaId();
            processor.process(Envelope.parse(mapper, saga.toString(), envelope(saga, "ValidatePayment"), "payment.commands"));
            processor.process(Envelope.parse(mapper, saga.toString(), envelope(saga, "PaymentValidated"), "saga.results"));
            var reserve = Envelope.parse(mapper, saga.toString(), envelope(saga, "ReserveBalance"), "balance.commands");
            UUID reservation = UUID.randomUUID();
            processor.process(new Envelope(UUID.randomUUID(), saga, saga, reserve.id(), "BalanceReserved",
                    mapper.createObjectNode().put("reservationId", reservation.toString())));
            UUID settlement = UUID.randomUUID();
            for (String state : new String[]{"NOT_FOUND", "PROCESSING"}) {
                report(saga, state, settlement);
                var pending = payments.find(saga);
                assertThat(pending.status()).isEqualTo("LIQUIDACAO_ENVIADA");
                assertThat(pending.steps().get(2).status()).isEqualTo("EXECUTANDO");
                assertThat(pending.failureReason()).isEqualTo("SETTLEMENT_OUTCOME_UNKNOWN");
                assertThat(count("outbox_events WHERE saga_id=? AND event_type IN ('ConfirmBalance','ReleaseBalance')", saga)).isZero();
            }
            report(saga, success ? "SETTLED" : "FAILED", settlement);
            assertThat(payments.find(saga).status()).isEqualTo(success ? "LIQUIDADO" : "COMPENSANDO");
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='SettlePayment'", saga)).isOne();
            var command = Envelope.parse(mapper, saga.toString(),
                    envelope(saga, success ? "ConfirmBalance" : "ReleaseBalance"), "balance.commands");
            assertThat(command.data().get("reservationId").asText()).isEqualTo(reservation.toString());
            processor.process(new Envelope(UUID.randomUUID(), saga, saga, command.id(),
                    success ? "BalanceConfirmed" : "BalanceReleased",
                    mapper.createObjectNode().put("reservationId", UUID.randomUUID().toString())));
            assertThat(payments.find(saga).status()).isEqualTo(success ? "LIQUIDADO" : "COMPENSANDO");
            transaction.setRollbackOnly();
        });
    }

    private void report(UUID saga, String state, UUID settlement) {
        UUID trigger = UUID.randomUUID();
        publisher.enqueue(saga, saga, trigger, "QuerySettlement", "settlement.commands", java.util.Map.of());
        var cause = db.queryForObject("""
                SELECT id FROM payment.outbox_events WHERE saga_id=? AND event_type='QuerySettlement'
                AND payload->>'causationId'=?
                """, UUID.class, saga, trigger.toString());
        var data = mapper.createObjectNode().put("status", state)
                .put("settlementId", state.equals("NOT_FOUND") ? null : settlement.toString())
                .put("failureReason", state.equals("FAILED") ? "SETTLEMENT_FAILED" : null);
        processor.process(new Envelope(UUID.randomUUID(), saga, saga, cause, "SettlementStatusReported", data));
    }

    @Autowired SettlementReconciliationScheduler scheduler;

    @Test
    void lostResponseReconcilesBeforeTheOriginalArrives() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,1000)", account);
        UUID saga = id(submit("81610000003000012341234567890123456789012345"));
        await().atMost(Duration.ofSeconds(30)).until(() -> db.queryForObject("""
                SELECT count(*) FROM settlement.outbox_events
                WHERE saga_id=? AND event_type='PaymentSettled' AND status='PENDING'
                """, Integer.class, saga) == 1);
        assertThat(payments.find(saga).status()).isEqualTo("LIQUIDACAO_ENVIADA");
        assertThat(db.queryForObject("""
                SELECT count(*) FROM balance.accounts WHERE id=? AND reserved_balance=300 AND available_balance=700
                """, Integer.class, account)).isOne();
        await().atMost(Duration.ofSeconds(15)).until(() -> payments.find(saga).status().equals("CONCLUIDO"));
        assertThat(count("processed_messages WHERE saga_id=? AND message_type='PaymentSettled'", saga)).isZero();
        assertThat(count("processed_messages WHERE saga_id=? AND message_type='SettlementStatusReported'", saga)).isOne();
        assertThat(count("saga_transitions WHERE saga_id=? AND reason='SETTLEMENT_TIMEOUT'", saga)).isOne();
        assertThat(payments.find(saga).failureReason()).isNull();
        assertThat(payments.find(saga).recoveryRequired()).isFalse();
        await().atMost(Duration.ofSeconds(15)).until(() ->
                count("processed_messages WHERE saga_id=? AND message_type='PaymentSettled'", saga) == 1);
        assertThat(payments.find(saga).status()).isEqualTo("CONCLUIDO");
        for (String type : new String[]{"SettlePayment", "QuerySettlement", "ConfirmBalance"}) {
            assertThat(count("outbox_events WHERE saga_id=? AND event_type=?", saga, type)).isOne();
        }
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ReleaseBalance'", saga)).isZero();
        assertFinancialResult(saga, "SETTLED", "CONFIRMED", 700);
    }

    @Test
    void queryTimeoutsStopAtThreeAndLateSuccessStillResolves() {
        tx.executeWithoutResult(transaction -> {
            UUID saga = payments.submit(key, account, LINE).summary().sagaId();
            processor.process(Envelope.parse(mapper, saga.toString(), envelope(saga,"ValidatePayment"), "payment.commands"));
            processor.process(Envelope.parse(mapper, saga.toString(), envelope(saga,"PaymentValidated"), "saga.results"));
            var reserve = Envelope.parse(mapper, saga.toString(), envelope(saga,"ReserveBalance"), "balance.commands");
            processor.process(new Envelope(UUID.randomUUID(), saga, saga, reserve.id(), "BalanceReserved",
                    mapper.createObjectNode().put("reservationId", UUID.randomUUID().toString())));
            var original = Envelope.parse(mapper, saga.toString(), envelope(saga,"SettlePayment"), "settlement.commands");
            var stale = new SettlementReconciliationScheduler.Due(saga, processor.load(saga).version(), 0, false, original.id(), saga);
            String expire = "UPDATE payment.saga_steps SET deadline_at=now() WHERE saga_id=? AND step_number=3";
            db.update(expire, saga);
            scheduler.poll();
            for (int attempt=1; attempt<=3; attempt++) {
                db.update(expire, saga);
                scheduler.poll();
                assertThat(count("outbox_events WHERE saga_id=? AND event_type='QuerySettlement'", saga)).isEqualTo(attempt);
                assertThat(count("saga_steps WHERE saga_id=? AND step_number=3 AND attempts=?", saga, attempt)).isOne();
                db.update("UPDATE payment.outbox_events SET status='PUBLISHED' WHERE saga_id=? AND event_type='QuerySettlement'", saga);
                scheduler.poll();
                if (attempt < 3) {
                    assertThat(count("""
                            saga_steps WHERE saga_id=? AND step_number=3
                              AND next_attempt_at>=now()+attempts*interval '1 second'
                            """, saga)).isOne();
                    db.update("UPDATE payment.saga_steps SET next_attempt_at=now() WHERE saga_id=? AND step_number=3", saga);
                    scheduler.poll();
                }
            }
            scheduler.poll();
            assertThat(payments.find(saga).recoveryRequired()).isTrue();
            assertThat(payments.find(saga).failureReason()).isEqualTo("SETTLEMENT_OUTCOME_UNKNOWN");
            assertThat(payments.find(saga).steps().get(2).failureReason()).isEqualTo("RECONCILIATION_RETRY_EXHAUSTED");
            assertThat(count("outbox_events WHERE saga_id=? AND event_type IN ('ReleaseBalance','ConfirmBalance')", saga)).isZero();
            processor.process(new Envelope(UUID.randomUUID(), saga, saga, original.id(), "PaymentSettled",
                    mapper.createObjectNode().put("settlementId", UUID.randomUUID().toString())
                            .put("settledAt", java.time.Instant.now().toString())));
            scheduler.reconcile(stale);
            assertThat(payments.find(saga).status()).isEqualTo("LIQUIDADO");
            assertThat(payments.find(saga).recoveryRequired()).isFalse();
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='QuerySettlement'", saga)).isEqualTo(3);
            assertThat(count("outbox_events WHERE saga_id=? AND event_type='ConfirmBalance'", saga)).isOne();
            transaction.setRollbackOnly();
        });
    }

    @Test
    void concurrentTimeoutLosesToCommittedSettlementResult() throws Exception {
        db.update("INSERT INTO balance.accounts(id,available_balance) VALUES (?,1000)", account);
        UUID saga = id(submit("81610000003000012341234567890123456789012345"));
        await().atMost(Duration.ofSeconds(30)).until(() -> db.queryForObject("""
                SELECT count(*) FROM settlement.outbox_events
                WHERE saga_id=? AND event_type='PaymentSettled' AND status='PENDING'
                """, Integer.class, saga) == 1);
        var raw = db.queryForObject("""
                SELECT payload::text FROM settlement.outbox_events WHERE saga_id=? AND event_type='PaymentSettled'
                """, String.class, saga);
        var result = Envelope.parse(mapper, saga.toString(), raw, "saga.results");
        var due = new SettlementReconciliationScheduler.Due(saga, processor.load(saga).version(),
                0, false, result.cause(), result.correlation());
        try (var pool = Executors.newSingleThreadExecutor()) {
            var timeout = tx.execute(status -> {
                processor.process(result);
                int blocker = db.queryForObject("SELECT pg_backend_pid()", Integer.class);
                var pending = pool.submit(() -> tx.executeWithoutResult(ignored -> scheduler.reconcile(due)));
                await().atMost(Duration.ofSeconds(2)).until(() -> db.queryForObject("""
                        SELECT EXISTS(SELECT FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid))
                            AND query LIKE '%UPDATE payment.saga_instances%')
                        """, Boolean.class, blocker));
                return pending;
            });
            timeout.get(5, TimeUnit.SECONDS);
        }
        await().atMost(Duration.ofSeconds(15)).until(() -> payments.find(saga).status().equals("CONCLUIDO"));
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='QuerySettlement'", saga)).isZero();
        assertThat(count("outbox_events WHERE saga_id=? AND event_type='ConfirmBalance'", saga)).isOne();
        assertFinancialResult(saga, "SETTLED", "CONFIRMED", 700);
    }
}
