package ru.nick.payments.payment.outbox;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import ru.nick.payments.common.EventJson;

/** Кладёт событие в outbox. Вызывать в той же транзакции, что и изменение данных. */
@Service
public class OutboxService {

    /** Сигнал публикатору: в outbox появилось событие. Обрабатывается только после коммита транзакции. */
    public record EventEnqueued() {
    }

    private final OutboxEventRepository repository;
    private final ApplicationEventPublisher events;
    private final OutboxTracing tracing;

    public OutboxService(OutboxEventRepository repository, ApplicationEventPublisher events, OutboxTracing tracing) {
        this.repository = repository;
        this.events = events;
        this.tracing = tracing;
    }

    public void enqueue(String topic, String key, Object event) {
        repository.save(new OutboxEvent(topic, key, EventJson.write(event), tracing.currentTraceParent()));
        events.publishEvent(new EventEnqueued());
    }
}
