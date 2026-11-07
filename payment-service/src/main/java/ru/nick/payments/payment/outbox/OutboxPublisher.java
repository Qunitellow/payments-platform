package ru.nick.payments.payment.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.TimeUnit;

/**
 * Периодически отправляет события из outbox в Kafka.
 * Гарантия доставки: как минимум один раз. Если сервис упадёт после отправки, но до фиксации
 * published_at, событие уйдёт повторно, поэтому потребители обязаны быть идемпотентными.
 */
@Component
@ConditionalOnProperty(name = "app.outbox.publisher.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH_SIZE = 100;

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;

    public OutboxPublisher(OutboxEventRepository repository, KafkaTemplate<String, String> kafka,
                           PlatformTransactionManager txManager) {
        this.repository = repository;
        this.kafka = kafka;
        this.tx = new TransactionTemplate(txManager);
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:500}")
    public void publishPending() {
        try {
            tx.executeWithoutResult(status -> {
                for (OutboxEvent event : repository.lockNextBatch(BATCH_SIZE)) {
                    send(event);
                    event.markPublished();
                }
            });
        } catch (RuntimeException e) {
            log.warn("Не удалось опубликовать события из outbox, повторим на следующем цикле: {}", e.toString());
        }
    }

    private void send(OutboxEvent event) {
        try {
            kafka.send(event.getTopic(), event.getMessageKey(), event.getPayload()).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (Exception e) {
            throw new IllegalStateException("Отправка в Kafka не удалась: " + event.getTopic(), e);
        }
    }
}
