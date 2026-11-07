package ru.nick.payments.notification.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import ru.nick.payments.common.Topics;

/** Топики notification-service. KafkaAdmin создаёт их, если их ещё нет. */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    NewTopic paymentsCompleted() {
        return TopicBuilder.name(Topics.PAYMENTS_COMPLETED).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentsCompletedDlt() {
        return TopicBuilder.name(Topics.PAYMENTS_COMPLETED_DLT).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
