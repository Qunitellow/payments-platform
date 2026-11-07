package ru.nick.payments.payment.outbox;

import org.springframework.stereotype.Service;
import ru.nick.payments.common.EventJson;

/** Кладёт событие в outbox. Вызывать в той же транзакции, что и изменение данных. */
@Service
public class OutboxService {

    private final OutboxEventRepository repository;

    public OutboxService(OutboxEventRepository repository) {
        this.repository = repository;
    }

    public void enqueue(String topic, String key, Object event) {
        repository.save(new OutboxEvent(topic, key, EventJson.write(event)));
    }
}
