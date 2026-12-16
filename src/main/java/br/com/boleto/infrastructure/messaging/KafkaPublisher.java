package br.com.boleto.infrastructure.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@EnableScheduling
class KafkaPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaPublisher.class);
    private final List<Outbox> outboxes;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;

    KafkaPublisher(List<Outbox> outboxes, KafkaTemplate<String, String> kafka, TransactionTemplate tx) {
        this.outboxes = outboxes;
        this.kafka = kafka;
        this.tx = tx;
    }

    // KafkaTemplate's default error listener can include the serialized financial payload.
    // The publisher handles send errors below using identifiers only.
    @Bean
    static ProducerListener<Object, Object> outboxProducerListener() {
        return new ProducerListener<>() {};
    }

    @Scheduled(fixedDelayString = "${payment.poll-ms:200}")
    void publish() throws InterruptedException {
        for (var outbox : outboxes) publish(outbox);
    }

    private void publish(Outbox outbox) throws InterruptedException {
        for (var event : outbox.pending()) {
            try {
                kafka.send(event.topic(), event.saga().toString(), event.envelope()).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            } catch (Exception failure) {
                log.warn("sagaId={} correlationId={} messageId={} attempt={} reason=KAFKA_SEND_FAILED",
                        event.saga(), event.correlation(), event.id(), event.attempts() + 1);
                tx.executeWithoutResult(ignored -> outbox.record(event, false));
                continue;
            }
            tx.executeWithoutResult(ignored -> outbox.record(event, true));
        }
    }
}
