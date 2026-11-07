package ru.nick.payments.fraud.messaging;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCheckedEvent;
import ru.nick.payments.common.PaymentCreatedEvent;
import ru.nick.payments.common.Topics;
import ru.nick.payments.fraud.domain.FraudDecision;
import ru.nick.payments.fraud.service.FraudService;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Читает payments.created, принимает решение и публикует payments.checked.
 * Если сервис упадёт между сохранением решения и отправкой, событие придёт повторно:
 * решение уже есть в БД, и мы просто отправим его ещё раз. Payment-service такие повторы игнорирует.
 */
@Component
public class PaymentCreatedListener {

    private final FraudService service;
    private final KafkaTemplate<String, String> kafka;

    public PaymentCreatedListener(FraudService service, KafkaTemplate<String, String> kafka) {
        this.service = service;
        this.kafka = kafka;
    }

    @KafkaListener(topics = Topics.PAYMENTS_CREATED)
    public void onCreated(String payload) throws Exception {
        PaymentCreatedEvent event = EventJson.read(payload, PaymentCreatedEvent.class);
        FraudDecision decision = service.decide(event);
        PaymentCheckedEvent checked = new PaymentCheckedEvent(decision.getId(), decision.getPaymentId(),
                decision.getAccountId(), decision.getDecision(), decision.getReason(), Instant.now());
        kafka.send(Topics.PAYMENTS_CHECKED, decision.getAccountId(), EventJson.write(checked))
                .get(10, TimeUnit.SECONDS);
    }
}
