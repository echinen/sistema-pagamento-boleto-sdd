package br.com.boleto.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
@EnableScheduling
class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final SagaStore store;

    OutboxPublisher(JdbcTemplate db, KafkaTemplate<String, String> kafka, TransactionTemplate tx, SagaStore store) {
        this.db = db;
        this.kafka = kafka;
        this.tx = tx;
        this.store = store;
    }

    // KafkaTemplate's default error listener can include the serialized financial payload.
    // The publisher handles send errors below using identifiers only.
    @Bean
    static ProducerListener<Object, Object> paymentProducerListener() {
        return new ProducerListener<>() {};
    }

    record Event(UUID id, UUID saga, String type, String topic, String envelope, int attempts) {}

    @Scheduled(fixedDelayString = "${payment.poll-ms:200}")
    void publish() throws InterruptedException {
        var events = db.query("""
                SELECT id,saga_id,event_type,topic,payload::text,attempts FROM payment.outbox_events
                WHERE status='PENDING' AND next_attempt_at<=now()
                ORDER BY next_attempt_at,created_at LIMIT 25
                """, (rs, i) -> new Event(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                rs.getString(3), rs.getString(4), rs.getString(5), rs.getInt(6)));
        for (var event : events) {
            try {
                kafka.send(event.topic(), event.saga().toString(), event.envelope()).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            } catch (Exception failure) {
                log.warn("sagaId={} messageId={} attempt={} reason=KAFKA_SEND_FAILED",
                        event.saga(), event.id(), event.attempts() + 1);
                tx.executeWithoutResult(ignored -> record(event, false));
                continue;
            }
            tx.executeWithoutResult(ignored -> record(event, true));
        }
    }

    void record(Event event, boolean ack) {
        String status = ack ? "PUBLISHED" : event.attempts() >= 2 ? "SUSPENDED" : "PENDING";
        int changed = db.update("""
                UPDATE payment.outbox_events SET status=?, attempts=attempts+1,
                  published_at=CASE WHEN ? THEN now() END, last_error=?,
                  next_attempt_at=CASE WHEN ? THEN now()+(attempts+1)*interval '1 second' END
                WHERE id=? AND status='PENDING' AND attempts=?
                """, status, ack, ack ? null : "KAFKA_SEND_FAILED", status.equals("PENDING"),
                event.id(), event.attempts());
        if (changed == 0) return;
        log.info("sagaId={} messageId={} messageType={} attempt={} outboxStatus={}",
                event.saga(), event.id(), event.type(), event.attempts() + 1, status);
        if (status.equals("PENDING")) return;
        int step = event.type().equals("ReserveBalance") ? 2 : 1;
        if (!ack) {
            db.update("""
                    UPDATE payment.saga_steps SET recovery_required=true,failure_reason='OUTBOX_SUSPENDED'
                    WHERE saga_id=? AND step_number=? AND status IN ('PENDENTE','EXECUTANDO')
                    """, event.saga(), step);
        } else if (event.type().equals("ValidatePayment") || step == 2) {
            // A fast result may already have completed the step before this ACK was recorded.
            int started = db.update("""
                    UPDATE payment.saga_steps SET status='EXECUTANDO',started_at=clock_timestamp(),
                        deadline_at=clock_timestamp()+interval '10 seconds'
                    WHERE saga_id=? AND step_number=? AND status='PENDENTE'
                    """, event.saga(), step);
            if (started == 1) {
                store.history(event.saga(), "STEP", step, "PENDENTE", "EXECUTANDO", event.type(), null);
            }
        }
    }
}
