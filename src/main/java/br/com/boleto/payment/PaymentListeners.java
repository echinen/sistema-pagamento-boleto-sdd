package br.com.boleto.payment;

import br.com.boleto.infrastructure.messaging.MessageHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class PaymentListeners {
    private final PaymentProcessor processor;
    private final MessageHandler handler;

    PaymentListeners(PaymentProcessor processor, MessageHandler handler) {
        this.processor = processor;
        this.handler = handler;
    }

    @KafkaListener(topics = "payment.commands", groupId = "payment-command-consumer")
    @KafkaListener(topics = "saga.results", groupId = "saga-result-consumer")
    public void receive(ConsumerRecord<String, String> record) throws InterruptedException {
        handler.handle(record, processor::process);
    }
}
