package ru.nick.payments.payment.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Берёт непубликованные события и блокирует строки. SKIP LOCKED позволяет нескольким
     * экземплярам сервиса работать параллельно, не публикуя одни и те же события.
     * Вызывать только внутри транзакции.
     */
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE published_at IS NULL
            ORDER BY created_at, id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("limit") int limit);

    long countByPublishedAtIsNull();

    /**
     * Удаляет пачку отправленных событий старше cutoff. Пачками, чтобы не держать долгую блокировку
     * и не раздувать одну транзакцию. Вызывать внутри транзакции.
     */
    @Modifying
    @Query(value = """
            DELETE FROM outbox_events
            WHERE id IN (
                SELECT id FROM outbox_events
                WHERE published_at < :cutoff
                LIMIT :limit
            )
            """, nativeQuery = true)
    int deletePublishedBefore(@Param("cutoff") Instant cutoff, @Param("limit") int limit);
}
