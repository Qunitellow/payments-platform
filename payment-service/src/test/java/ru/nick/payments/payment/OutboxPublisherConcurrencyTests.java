package ru.nick.payments.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.outbox.OutboxCleaner;
import ru.nick.payments.payment.outbox.OutboxEvent;
import ru.nick.payments.payment.outbox.OutboxEventRepository;
import ru.nick.payments.payment.outbox.OutboxPublisher;
import ru.nick.payments.payment.outbox.OutboxTracing;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Outbox при нескольких экземплярах сервиса и очистка таблицы.
 * Публикатор приложения выключен: два публикатора создаются вручную, как два экземпляра payment-service
 * над одной базой.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:tc:postgresql:17:///payment",
        "spring.datasource.username=test",
        "spring.datasource.password=test",
        "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
        "app.outbox.publisher.enabled=false",
        "app.outbox.cleanup.interval-ms=3600000"
})
@EmbeddedKafka(
        partitions = Topics.PARTITIONS,
        topics = Topics.PAYMENTS_CHECKED,
        brokerProperties = "auto.create.topics.enable=false",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class OutboxPublisherConcurrencyTests {

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    @Autowired
    OutboxEventRepository outbox;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    PlatformTransactionManager txManager;

    @Autowired
    OutboxCleaner cleaner;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    OutboxTracing tracing;

    @Test
    void twoPublishersSendEveryEventExactlyOnce() throws Exception {
        String prefix = "acc-two-" + UUID.randomUUID() + "-";
        int events = 300;
        TransactionTemplate tx = new TransactionTemplate(txManager);
        tx.executeWithoutResult(s -> IntStream.range(0, events).forEach(i ->
                outbox.save(new OutboxEvent(Topics.PAYMENTS_CREATED, prefix + i, "{\"n\":" + i + "}"))));

        OutboxPublisher first = publisher();
        OutboxPublisher second = publisher();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try (KafkaTestClient kafkaClient = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CREATED)) {
            List<Future<?>> runs = List.of(
                    pool.submit(() -> { await(start); first.publishPending(); }),
                    pool.submit(() -> { await(start); second.publishPending(); }));
            start.countDown();
            for (Future<?> run : runs) {
                run.get();
            }

            List<ConsumerRecord<String, String>> received = kafkaClient.collectByKeyPrefix(
                    prefix, events, Duration.ofSeconds(20), Duration.ofSeconds(2));

            assertThat(received).hasSize(events);
            assertThat(received.stream().map(ConsumerRecord::key).distinct()).hasSize(events);
            assertThat(outbox.countByPublishedAtIsNull()).isZero();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void cleanerDeletesOnlyOldPublishedEvents() {
        OutboxEvent oldPublished = new OutboxEvent(Topics.PAYMENTS_CREATED, "acc-old", "{}");
        OutboxEvent recentPublished = new OutboxEvent(Topics.PAYMENTS_CREATED, "acc-recent", "{}");
        OutboxEvent pending = new OutboxEvent(Topics.PAYMENTS_CREATED, "acc-pending", "{}");
        oldPublished.markPublished();
        recentPublished.markPublished();
        outbox.saveAll(List.of(oldPublished, recentPublished, pending));
        // Срок хранения по умолчанию сутки: отодвигаем отправку на двое суток назад
        jdbc.update("UPDATE outbox_events SET published_at = now() - interval '2 days' WHERE id = ?",
                oldPublished.getId());

        cleaner.cleanUp();

        assertThat(outbox.existsById(oldPublished.getId())).isFalse();
        assertThat(outbox.existsById(recentPublished.getId())).isTrue();
        assertThat(outbox.existsById(pending.getId())).isTrue();
    }

    private OutboxPublisher publisher() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.initialize();
        return new OutboxPublisher(outbox, kafka, txManager, scheduler, tracing);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
