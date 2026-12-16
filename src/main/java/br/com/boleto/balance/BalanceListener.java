package br.com.boleto.balance;

import br.com.boleto.infrastructure.messaging.MessageHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class BalanceListener {
    private final MessageHandler handler;
    private final BalanceProcessor processor;

    BalanceListener(MessageHandler handler, BalanceProcessor processor) {
        this.handler = handler;
        this.processor = processor;
    }

    @KafkaListener(topics = "balance.commands", groupId = "balance-command-consumer")
    public void receive(ConsumerRecord<String, String> record) throws InterruptedException {
        handler.handle(record, processor::process);
    }
}
