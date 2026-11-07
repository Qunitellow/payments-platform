package ru.nick.payments.payment.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Периодически отправляет события из outbox в Kafka.
 * <p>
 * Гарантия доставки: как минимум один раз. Если сервис упадёт после отправки, но до фиксации
 * published_at, событие уйдёт повторно, поэтому потребители обязаны быть идемпотентными.
 * <p>
 * События пачки отправляются в Kafka все сразу, а подтверждения ждём одним ожиданием на всю пачку.
 * Раньше каждое событие ждало своё подтверждение (acks=all), и публикатор упирался примерно
 * в 60 событий в секунду (нагрузочный тест, этап 5). Порядок в партиции сохраняется: при acks=all
 * продюсер по умолчанию идемпотентный и не переставляет сообщения даже при повторах.
 * Если пачка была полной, следующая берётся сразу, без паузы.
 * <p>
 * Несколько экземпляров сервиса публикуют параллельно: {@code FOR UPDATE SKIP LOCKED} отдаёт каждому
 * свои строки, событие уходит один раз. Цена: строгий порядок событий одного счёта между пачками
 * разных экземпляров не гарантирован. Здесь это допустимо: события одного платежа (created и completed)
 * разнесены во времени решением антифрода, а правило VELOCITY считает операции по времени в БД.
 */
@Component
@ConditionalOnProperty(name = "app.outbox.publisher.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH_SIZE = 100;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final TaskScheduler scheduler;
    private final OutboxTracing tracing;
    private final AtomicBoolean wakeUpScheduled = new AtomicBoolean();

    public OutboxPublisher(OutboxEventRepository repository, KafkaTemplate<String, String> kafka,
                           PlatformTransactionManager txManager, TaskScheduler scheduler, OutboxTracing tracing) {
        this.repository = repository;
        this.kafka = kafka;
        this.tx = new TransactionTemplate(txManager);
        this.scheduler = scheduler;
        this.tracing = tracing;
    }

    /**
     * Будит публикатор сразу после коммита транзакции с новым событием, не дожидаясь опроса.
     * До коммита будить нельзя: строка ещё не видна другим транзакциям. Запуск идёт на том же
     * однопоточном планировщике, что и опрос, поэтому внутри экземпляра публикатор не работает
     * параллельно сам с собой. Флаг склеивает пробуждения: пока запуск стоит в очереди, новый не ставится.
     * Сбрасывается флаг в начале запуска, поэтому событие, закоммиченное во время работы, вызовет ещё один.
     */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onEventEnqueued(OutboxService.EventEnqueued signal) {
        if (wakeUpScheduled.compareAndSet(false, true)) {
            scheduler.schedule(() -> {
                wakeUpScheduled.set(false);
                publishPending();
            }, Instant.now());
        }
    }

    /** Опрос по расписанию страхует пробуждение: например, если сервис упал между коммитом и отправкой. */
    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:1000}")
    public void publishPending() {
        try {
            Integer published;
            do {
                published = tx.execute(status -> publishBatch());
            } while (published != null && published == BATCH_SIZE);
        } catch (RuntimeException e) {
            log.warn("Не удалось опубликовать события из outbox, повторим на следующем цикле: {}", e.toString());
        }
    }

    /** Отправляет пачку и помечает её опубликованной. Любая ошибка откатывает транзакцию: пачка уйдёт повторно. */
    private int publishBatch() {
        List<OutboxEvent> batch = repository.lockNextBatch(BATCH_SIZE);
        if (batch.isEmpty()) {
            return 0;
        }
        // Каждое событие уходит в трейсе запроса, который его создал (traceparent сохранён в outbox)
        CompletableFuture<?>[] sends = batch.stream()
                .map(event -> tracing.inTrace(event.getTraceParent(), "outbox publish " + event.getTopic(),
                        () -> kafka.send(event.getTopic(), event.getMessageKey(), event.getPayload())))
                .toArray(CompletableFuture[]::new);
        try {
            CompletableFuture.allOf(sends).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Отправка пачки outbox в Kafka не удалась", e);
        }
        batch.forEach(OutboxEvent::markPublished);
        return batch.size();
    }
}
