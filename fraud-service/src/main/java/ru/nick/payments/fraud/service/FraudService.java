package ru.nick.payments.fraud.service;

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

    public FraudService(FraudDecisionRepository repository, FraudRules rules, FraudProperties properties,
                        PlatformTransactionManager txManager) {
        this.repository = repository;
        this.rules = rules;
        this.properties = properties;
        this.tx = new TransactionTemplate(txManager);
    }

    /**
     * Принимает решение по платежу. Идемпотентно: для уже обработанного платежа возвращает
     * сохранённое решение, поэтому повторная доставка события безопасна. Уникальность
     * payment_id в БД играет роль таблицы обработанных сообщений.
     */
    public FraudDecision decide(PaymentCreatedEvent event) {
        return tx.execute(status -> repository.findByPaymentId(event.paymentId()).orElseGet(() -> {
            boolean known = repository.existsByAccountId(event.accountId());
            long recent = repository.countByAccountIdAndCreatedAtAfter(
                    event.accountId(), Instant.now().minus(properties.window()));
            FraudRules.Verdict verdict = rules.evaluate(event.amount(), known, recent);
            return repository.save(new FraudDecision(event.paymentId(), event.accountId(),
                    event.amount(), verdict.decision(), verdict.reason()));
        }));
    }
}
