package br.com.boleto.settlement;

import br.com.boleto.infrastructure.messaging.MessageHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class SettlementListener {
    private final MessageHandler handler;
    private final SettlementProcessor processor;

    SettlementListener(MessageHandler handler, SettlementProcessor processor) {
        this.handler = handler;
        this.processor = processor;
    }

    @KafkaListener(topics = "settlement.commands", groupId = "settlement-command-consumer")
    public void receive(ConsumerRecord<String, String> record) throws InterruptedException {
        handler.handle(record, processor::process);
    }
}
