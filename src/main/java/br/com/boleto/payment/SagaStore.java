package br.com.boleto.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Repository
class SagaStore {
    private static final Logger log = LoggerFactory.getLogger(SagaStore.class);
    private final JdbcTemplate db;
    private final ObjectMapper mapper;

    SagaStore(JdbcTemplate db, ObjectMapper mapper) {
        this.db = db;
        this.mapper = mapper;
    }

    void step(UUID saga, int number, String name, String event) {
        db.update("""
                INSERT INTO payment.saga_steps(id,saga_id,step_number,step_name,status,attempts)
                VALUES (?,?,?,?,'PENDENTE',1)
                """, UUID.randomUUID(), saga, number, name);
        history(saga, "STEP", number, null, "PENDENTE", event, null);
    }

    void history(UUID saga, String category, int step, String from, String to, String event, String reason) {
        db.update("""
                INSERT INTO payment.saga_transitions
                (saga_id,category,step_number,previous_status,new_status,event_type,reason)
                VALUES (?,?,?,?,?,?,?)
                """, saga, category, step, from, to, event, reason);
        log.info("sagaId={} step={} category={} previousStatus={} newStatus={} messageType={} reasonCode={}",
                saga, step, category, from, to, event, reason);
    }

    void enqueue(UUID saga, UUID correlation, UUID cause, String type, String topic, Map<String, ?> data) {
        UUID id = UUID.randomUUID();
        var envelope = mapper.createObjectNode();
        envelope.put("messageId", id.toString()).put("messageType", type).put("messageVersion", 1)
                .put("sagaId", saga.toString()).put("correlationId", correlation.toString())
                .put("causationId", cause == null ? null : cause.toString())
                .put("occurredAt", Instant.now().toString()).set("payload", mapper.valueToTree(data));
        db.update("""
                INSERT INTO payment.outbox_events(id,saga_id,event_type,topic,payload)
                VALUES (?,?,?,?,?::jsonb)
                """, id, saga, type, topic, envelope.toString());
        log.info("sagaId={} correlationId={} messageId={} messageType={} action=ENQUEUE", saga, correlation, id, type);
    }
}
