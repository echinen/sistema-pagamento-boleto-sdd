package br.com.boleto.infrastructure.messaging;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.WebApplicationType;
import org.springframework.kafka.core.KafkaAdmin;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaTopicsIT {
    private static final List<String> TOPICS = List.of(
            "payment.commands", "balance.commands", "settlement.commands", "saga.results");

    @Test
    void keepsTopicIdsAndTopologyAcrossRestarts() throws Exception {
        var firstStart = startAndInspect();
        assertThat(startAndInspect()).isEqualTo(firstStart);
    }

    private List<String> startAndInspect() throws Exception {
        try (var context = new SpringApplicationBuilder(KafkaAutoConfiguration.class, KafkaTopics.class)
                .web(WebApplicationType.NONE).run();
             var admin = Admin.create(context.getBean(KafkaAdmin.class).getConfigurationProperties())) {
            var topics = admin.describeTopics(TOPICS).allTopicNames().get(20, TimeUnit.SECONDS);
            assertThat(topics).containsOnlyKeys(TOPICS);
            for (TopicDescription topic : topics.values()) {
                assertThat(topic.partitions()).hasSize(3)
                        .allSatisfy(partition -> assertThat(partition.replicas()).hasSize(1));
            }
            return TOPICS.stream().map(name -> topics.get(name).topicId().toString()).toList();
        }
    }
}
