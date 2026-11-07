package ru.nick.payments.notification.messaging;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import ru.nick.payments.common.Topics;
import tools.jackson.core.JacksonException;

/**
 * Повторы и dead-letter для всех @KafkaListener сервиса. Spring Boot сам подключает этот бин к фабрике слушателей.
 * <p>
 * Ошибка обработки повторяется с экспоненциальной паузой. После последней неудачи сообщение уходит
 * в {@code <топик>.DLT} (та же партиция), смещение фиксируется, и партиция читается дальше.
 * Сломанный JSON повторять бессмысленно, он уходит в DLT сразу.
 * <p>
 * Повторы блокирующие: пока идут повторы, остальные сообщения этой партиции ждут. Зато сохраняется
 * порядок событий одного счёта. Неблокирующие повторы через отдельные retry-топики порядок нарушают.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafka,
            @Value("${app.kafka.retry.max-retries:3}") int maxRetries,
            @Value("${app.kafka.retry.initial-interval-ms:500}") long initialIntervalMs,
            @Value("${app.kafka.retry.max-interval-ms:5000}") long maxIntervalMs) {
        DeadLetterPublishingRecoverer toDlt = new DeadLetterPublishingRecoverer(kafka,
                (record, ex) -> new TopicPartition(record.topic() + Topics.DLT_SUFFIX, record.partition()));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(maxIntervalMs);

        DefaultErrorHandler handler = new DefaultErrorHandler(toDlt, backOff);
        handler.addNotRetryableExceptions(JacksonException.class);
        return handler;
    }
}
