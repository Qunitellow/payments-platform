package ru.nick.payments.payment.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;

/**
 * Удаляет из outbox события, отправленные раньше чем retention назад. Без очистки таблица растёт
 * бесконечно. Отправленные события какое-то время хранятся для разбора инцидентов.
 * <p>
 * Несколько экземпляров сервиса могут чистить одновременно: удаление идемпотентно, в худшем случае
 * два экземпляра конкурируют за одни строки. Отдельная блокировка (ShedLock) здесь не нужна.
 */
@Component
@ConditionalOnProperty(name = "app.outbox.cleanup.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxCleaner {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleaner.class);
    private static final int BATCH_SIZE = 1000;

    private final OutboxEventRepository repository;
    private final TransactionTemplate tx;
    private final Duration retention;

    public OutboxCleaner(OutboxEventRepository repository, PlatformTransactionManager txManager,
                         @Value("${app.outbox.cleanup.retention:24h}") Duration retention) {
        this.repository = repository;
        this.tx = new TransactionTemplate(txManager);
        this.retention = retention;
    }

    @Scheduled(fixedDelayString = "${app.outbox.cleanup.interval-ms:60000}")
    public void cleanUp() {
        Instant cutoff = Instant.now().minus(retention);
        int total = 0;
        try {
            Integer deleted;
            do {
                deleted = tx.execute(status -> repository.deletePublishedBefore(cutoff, BATCH_SIZE));
                total += deleted == null ? 0 : deleted;
            } while (deleted != null && deleted == BATCH_SIZE);
        } catch (RuntimeException e) {
            log.warn("Очистка outbox не удалась, повторим на следующем цикле: {}", e.toString());
        }
        if (total > 0) {
            log.info("Удалено отправленных событий outbox старше {}: {}", retention, total);
        }
    }
}
