package ru.nick.payments.fraud.service;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.nick.payments.common.PaymentCreatedEvent;
import ru.nick.payments.fraud.domain.FraudDecision;
import ru.nick.payments.fraud.domain.FraudDecisionRepository;
import ru.nick.payments.fraud.rules.FraudProperties;
import ru.nick.payments.fraud.rules.FraudRules;

import java.time.Instant;

@Service
public class FraudService {

    private final FraudDecisionRepository repository;
    private final FraudRules rules;
    private final FraudProperties properties;
    private final TransactionTemplate tx;

    private final MeterRegistry meters;

    public FraudService(FraudDecisionRepository repository, FraudRules rules, FraudProperties properties,
                        PlatformTransactionManager txManager, MeterRegistry meters) {
        this.repository = repository;
        this.rules = rules;
        this.properties = properties;
        this.tx = new TransactionTemplate(txManager);
        this.meters = meters;
    }

    /**
     * Принимает решение по платежу. Идемпотентно: для уже обработанного платежа возвращает
     * сохранённое решение, поэтому повторная доставка события безопасна. Уникальность
     * payment_id в БД играет роль таблицы обработанных сообщений.
     */
    public FraudDecision decide(PaymentCreatedEvent event) {
        boolean[] isNew = {false};
        FraudDecision decision = tx.execute(status -> repository.findByPaymentId(event.paymentId()).orElseGet(() -> {
            boolean known = repository.existsByAccountId(event.accountId());
            long recent = repository.countByAccountIdAndCreatedAtAfter(
                    event.accountId(), Instant.now().minus(properties.window()));
            FraudRules.Verdict verdict = rules.evaluate(event.amount(), known, recent);
            isNew[0] = true;
            return repository.save(new FraudDecision(event.paymentId(), event.accountId(),
                    event.amount(), verdict.decision(), verdict.reason()));
        }));
        // Считаем после фиксации транзакции и только новые решения: повторная доставка метрику не искажает
        if (isNew[0]) {
            meters.counter("fraud.decisions",
                    "decision", decision.getDecision().name(),
                    "rule", ruleOf(decision.getReason())).increment();
        }
        return decision;
    }

    /** Код правила из причины: "VELOCITY: ..." даёт VELOCITY, одобрение даёт OK. */
    private static String ruleOf(String reason) {
        int colon = reason.indexOf(':');
        return colon < 0 ? reason : reason.substring(0, colon);
    }
}
