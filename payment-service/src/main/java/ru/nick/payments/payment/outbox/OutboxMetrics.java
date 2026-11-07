package ru.nick.payments.payment.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Метрика {@code outbox_pending}: сколько событий ждут отправки в Kafka. Если она растёт,
 * значит Kafka недоступна или публикатор не успевает. Считается запросом к БД при каждом сборе метрик
 * (раз в 15 с), для учебной нагрузки это дёшево.
 */
@Component
public class OutboxMetrics {

    public OutboxMetrics(OutboxEventRepository repository, MeterRegistry meters) {
        Gauge.builder("outbox.pending", repository, OutboxEventRepository::countByPublishedAtIsNull)
                .description("События outbox, ещё не отправленные в Kafka")
                .register(meters);
    }
}
