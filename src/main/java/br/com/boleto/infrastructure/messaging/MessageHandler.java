package br.com.boleto.infrastructure.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;

@Component
public class MessageHandler {
    private static final Logger log = LoggerFactory.getLogger(MessageHandler.class);
    private final ObjectMapper mapper;

    MessageHandler(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Bean
    static CommonContainerStoppingErrorHandler stopOnFailure() {
        return new CommonContainerStoppingErrorHandler();
    }

    public void handle(ConsumerRecord<String, String> record, Consumer<Envelope> process) throws InterruptedException {
        Envelope message;
        try {
            message = Envelope.parse(mapper, record.key(), record.value(), record.topic());
        } catch (IllegalArgumentException invalid) {
            log.error("topic={} partition={} offset={} reason=INVALID_MESSAGE",
                    record.topic(), record.partition(), record.offset());
            throw invalid;
        }
        // Each call crosses the transaction proxy. RECORD commits only after successful return.
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                process.accept(message);
                return;
            } catch (RuntimeException error) {
                log.warn("sagaId={} correlationId={} messageId={} attempt={} reason={}",
                        message.saga(), message.correlation(), message.id(), attempt, error.getClass().getSimpleName());
                if (attempt == 3 || error instanceof IllegalArgumentException) {
                    throw new IllegalStateException("CONSUMER_STOPPED");
                }
                Thread.sleep(attempt * 1000L);
            }
        }
    }
}
