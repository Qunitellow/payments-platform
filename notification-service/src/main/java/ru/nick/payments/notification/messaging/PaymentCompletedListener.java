package ru.nick.payments.notification.messaging;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCompletedEvent;
import ru.nick.payments.common.Topics;
import ru.nick.payments.notification.service.NotificationService;

/** Читает итог платежа. Ошибки обрабатывает KafkaErrorHandlingConfig: повторы, затем DLT. */
@Component
public class PaymentCompletedListener {

    private final NotificationService service;

    public PaymentCompletedListener(NotificationService service) {
        this.service = service;
    }

    @KafkaListener(topics = Topics.PAYMENTS_COMPLETED)
    public void onCompleted(String payload) {
        service.handle(EventJson.read(payload, PaymentCompletedEvent.class));
    }
}
