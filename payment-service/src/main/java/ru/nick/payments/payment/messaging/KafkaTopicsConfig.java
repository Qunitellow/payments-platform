package ru.nick.payments.payment.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import ru.nick.payments.common.Topics;

@Configuration
public class KafkaTopicsConfig {

    @Bean
    NewTopic paymentsCreated() {
        return TopicBuilder.name(Topics.PAYMENTS_CREATED).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentsChecked() {
        return TopicBuilder.name(Topics.PAYMENTS_CHECKED).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    /** DLT для топика, который читает payment-service. */
    @Bean
    NewTopic paymentsCheckedDlt() {
        return TopicBuilder.name(Topics.PAYMENTS_CHECKED_DLT).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentsCompleted() {
        return TopicBuilder.name(Topics.PAYMENTS_COMPLETED).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
