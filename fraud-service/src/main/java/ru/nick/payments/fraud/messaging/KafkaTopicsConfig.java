package ru.nick.payments.fraud.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import ru.nick.payments.common.Topics;

/**
 * Объявляет топики, которые читает и пишет fraud-service. KafkaAdmin создаёт их, если их ещё нет,
 * поэтому порядок запуска сервисов не важен.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    NewTopic paymentsCreated() {
        return TopicBuilder.name(Topics.PAYMENTS_CREATED).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentsCreatedDlt() {
        return TopicBuilder.name(Topics.PAYMENTS_CREATED_DLT).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentsChecked() {
        return TopicBuilder.name(Topics.PAYMENTS_CHECKED).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
