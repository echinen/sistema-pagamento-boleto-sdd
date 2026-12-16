package br.com.boleto.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.stereotype.Component;

@Component
class PaymentListeners {
    private static final Logger log = LoggerFactory.getLogger(PaymentListeners.class);
    private final PaymentProcessor processor;
    private final ObjectMapper mapper;

    PaymentListeners(PaymentProcessor processor, ObjectMapper mapper) {
        this.processor = processor;
        this.mapper = mapper;
    }

    @Bean
    static CommonContainerStoppingErrorHandler stopOnFailure() {
        return new CommonContainerStoppingErrorHandler();
    }

    @KafkaListener(topics = "payment.commands", groupId = "payment-command-consumer")
    @KafkaListener(topics = "saga.results", groupId = "saga-result-consumer")
    public void receive(ConsumerRecord<String, String> record) throws InterruptedException {
        PaymentMessage message;
        try {
            message = PaymentMessage.parse(mapper, record.key(), record.value(), record.topic());
        } catch (IllegalArgumentException invalid) {
            log.error("topic={} partition={} offset={} reason=INVALID_MESSAGE",
                    record.topic(), record.partition(), record.offset());
            throw invalid;
        }
        // Each call crosses the transaction proxy. RECORD commits only after successful return.
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                processor.process(message);
                return;
            } catch (RuntimeException error) {
                log.warn("sagaId={} correlationId={} messageId={} attempt={} reason={}",
                        message.saga(), message.correlation(), message.id(), attempt, error.getClass().getSimpleName());
                if (attempt == 3 || error instanceof IllegalArgumentException) {
                    throw new IllegalStateException("PAYMENT_CONSUMER_STOPPED");
                }
                Thread.sleep(attempt * 1000L);
            }
        }
    }
}
