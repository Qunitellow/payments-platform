package ru.nick.payments.fraud.rules;

import org.springframework.stereotype.Component;
import ru.nick.payments.common.PaymentStatus;

import java.math.BigDecimal;

/** Правила скоринга без зависимости от БД и Kafka, поэтому легко тестируются. */
@Component
public class FraudRules {

    public record Verdict(PaymentStatus decision, String reason) {
    }

    private final FraudProperties properties;

    public FraudRules(FraudProperties properties) {
        this.properties = properties;
    }

    /**
     * @param amount             сумма платежа
     * @param knownAccount       были ли по счёту прошлые операции
     * @param operationsInWindow число операций по счёту за последнее окно (текущая не учитывается)
     */
    public Verdict evaluate(BigDecimal amount, boolean knownAccount, long operationsInWindow) {
        if (operationsInWindow >= properties.maxOperationsPerWindow()) {
            return new Verdict(PaymentStatus.REJECTED,
                    "VELOCITY: %d операций за %d с, лимит %d".formatted(
                            operationsInWindow, properties.window().toSeconds(), properties.maxOperationsPerWindow()));
        }
        if (!knownAccount && amount.compareTo(properties.newAccountMaxAmount()) > 0) {
            return new Verdict(PaymentStatus.REJECTED,
                    "NEW_ACCOUNT_LIMIT: сумма %s больше %s для нового счёта".formatted(
                            amount.toPlainString(), properties.newAccountMaxAmount().toPlainString()));
        }
        return new Verdict(PaymentStatus.APPROVED, "OK");
    }
}
