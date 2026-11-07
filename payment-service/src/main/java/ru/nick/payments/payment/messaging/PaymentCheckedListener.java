package ru.nick.payments.payment.messaging;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCheckedEvent;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.service.PaymentService;

/** Принимает решение антифрода и завершает платёж. */
@Component
public class PaymentCheckedListener {

    private final PaymentService service;

    public PaymentCheckedListener(PaymentService service) {
        this.service = service;
    }

    @KafkaListener(topics = Topics.PAYMENTS_CHECKED)
    public void onChecked(String payload) {
        PaymentCheckedEvent event = EventJson.read(payload, PaymentCheckedEvent.class);
        service.applyDecision(event.paymentId(), event.decision(), event.reason());
    }
}
