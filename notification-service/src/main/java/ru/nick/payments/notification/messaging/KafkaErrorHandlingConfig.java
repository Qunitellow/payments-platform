package ru.nick.payments.notification.messaging;

import io.micrometer.core.instrument.MeterRegistry;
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
 * <p>
 * Каждое сообщение в DLT считается метрикой {@code kafka_dlt_messages_total{topic}}, на неё настроен алерт.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    static final String DLT_COUNTER = "kafka.dlt.messages";

    @Bean
    DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> kafka,
            MeterRegistry meters,
            @Value("${app.kafka.retry.max-retries:3}") int maxRetries,
            @Value("${app.kafka.retry.initial-interval-ms:500}") long initialIntervalMs,
            @Value("${app.kafka.retry.max-interval-ms:5000}") long maxIntervalMs) {
        // Регистрируем счётчик заранее со значением 0: иначе Prometheus увидит ряд только после первого
        // сообщения в DLT, increase() его не заметит и алерт не сработает
        meters.counter(DLT_COUNTER, "topic", Topics.PAYMENTS_COMPLETED);

        DeadLetterPublishingRecoverer toDlt = new DeadLetterPublishingRecoverer(kafka,
                (record, ex) -> new TopicPartition(record.topic() + Topics.DLT_SUFFIX, record.partition()));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(maxIntervalMs);

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            toDlt.accept(record, ex);
            meters.counter(DLT_COUNTER, "topic", record.topic()).increment();
        }, backOff);
        handler.addNotRetryableExceptions(JacksonException.class);
        return handler;
    }
}
