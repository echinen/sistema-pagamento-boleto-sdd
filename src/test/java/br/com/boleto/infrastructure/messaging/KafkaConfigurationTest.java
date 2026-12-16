package br.com.boleto.infrastructure.messaging;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.ProducerFactory;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigurationTest {
    @Test
    void configuresReliableDeliveryWithoutAutomaticOffsetCommits() {
        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(KafkaAutoConfiguration.class)
                .run(context -> {
                    var producer = context.getBean(ProducerFactory.class).getConfigurationProperties();
                    var consumer = context.getBean(ConsumerFactory.class).getConfigurationProperties();
                    assertThat(producer.get("acks")).isEqualTo("all");
                    assertThat(producer.get("enable.idempotence").toString()).isEqualTo("true");
                    assertThat(consumer.get("enable.auto.commit")).isEqualTo(false);
                });
    }
}
