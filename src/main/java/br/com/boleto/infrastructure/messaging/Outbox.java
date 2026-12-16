package br.com.boleto.infrastructure.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public abstract class Outbox {
    private static final Logger log = LoggerFactory.getLogger(Outbox.class);
    protected final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final String table;

    protected Outbox(JdbcTemplate db, ObjectMapper mapper, String schema) {
        this.db = db;
        this.mapper = mapper;
        this.table = schema + ".outbox_events";
    }

    public record Event(UUID id, UUID saga, String correlation, String type, String topic, String envelope, int attempts) {}

    public void enqueue(UUID saga, UUID correlation, UUID cause, String type, String topic, Map<String, ?> data) {
        enqueueAfter(saga, correlation, cause, type, topic, data, 0);
    }

    public void enqueueAfter(UUID saga, UUID correlation, UUID cause, String type, String topic,
                             Map<String, ?> data, long delayMs) {
        UUID id = UUID.randomUUID();
        var envelope = mapper.createObjectNode();
        envelope.put("messageId", id.toString()).put("messageType", type).put("messageVersion", 1)
                .put("sagaId", saga.toString()).put("correlationId", correlation.toString())
                .put("causationId", cause == null ? null : cause.toString())
                .put("occurredAt", Instant.now().toString()).set("payload", mapper.valueToTree(data));
        db.update("""
                INSERT INTO %s(id,saga_id,event_type,topic,payload,next_attempt_at)
                VALUES (?,?,?,?,?::jsonb,clock_timestamp()+?*interval '1 millisecond')
                """.formatted(table), id, saga, type, topic, envelope.toString(), delayMs);
        log.info("sagaId={} correlationId={} messageId={} messageType={} action=ENQUEUE", saga, correlation, id, type);
    }

    List<Event> pending() {
        return db.query("""
                SELECT id,saga_id,event_type,topic,payload::text,attempts,payload->>'correlationId' FROM %s
                WHERE status='PENDING' AND next_attempt_at<=now()
                ORDER BY next_attempt_at,created_at LIMIT 25
                """.formatted(table), (rs, i) -> new Event(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                rs.getString(7), rs.getString(3), rs.getString(4), rs.getString(5), rs.getInt(6)));
    }

    public void record(Event event, boolean ack) {
        String status = ack ? "PUBLISHED" : event.attempts() >= 2 ? "SUSPENDED" : "PENDING";
        int changed = db.update("""
                UPDATE %s SET status=?, attempts=attempts+1,
                  published_at=CASE WHEN ? THEN now() END, last_error=?,
                  next_attempt_at=CASE WHEN ? THEN now()+(attempts+1)*interval '1 second' END
                WHERE id=? AND status='PENDING' AND attempts=?
                """.formatted(table), status, ack, ack ? null : "KAFKA_SEND_FAILED", status.equals("PENDING"),
                event.id(), event.attempts());
        if (changed == 0) return;
        log.info("sagaId={} correlationId={} messageId={} messageType={} attempt={} outboxStatus={}",
                event.saga(), event.correlation(), event.id(), event.type(), event.attempts() + 1, status);
        if (!status.equals("PENDING")) afterDelivery(event, ack);
    }

    protected void afterDelivery(Event event, boolean ack) {}
}
