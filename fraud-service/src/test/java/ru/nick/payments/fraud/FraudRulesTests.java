package ru.nick.payments.fraud;

import org.junit.jupiter.api.Test;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.fraud.rules.FraudProperties;
import ru.nick.payments.fraud.rules.FraudRules;

import java.math.BigDecimal;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class FraudRulesTests {

    private final FraudRules rules = new FraudRules(
            new FraudProperties(new BigDecimal("500000"), 5, Duration.ofSeconds(60)));

    @Test
    void approvesOrdinaryPayment() {
        FraudRules.Verdict v = rules.evaluate(new BigDecimal("1500.00"), true, 2);

        assertThat(v.decision()).isEqualTo(PaymentStatus.APPROVED);
        assertThat(v.reason()).isEqualTo("OK");
    }

    @Test
    void rejectsLargeAmountForNewAccount() {
        FraudRules.Verdict v = rules.evaluate(new BigDecimal("500000.01"), false, 0);

        assertThat(v.decision()).isEqualTo(PaymentStatus.REJECTED);
        assertThat(v.reason()).startsWith("NEW_ACCOUNT_LIMIT");
    }

    @Test
    void approvesAmountExactlyAtLimitForNewAccount() {
        FraudRules.Verdict v = rules.evaluate(new BigDecimal("500000.00"), false, 0);

        assertThat(v.decision()).isEqualTo(PaymentStatus.APPROVED);
    }

    @Test
    void approvesLargeAmountForKnownAccount() {
        FraudRules.Verdict v = rules.evaluate(new BigDecimal("900000.00"), true, 1);

        assertThat(v.decision()).isEqualTo(PaymentStatus.APPROVED);
    }

    @Test
    void rejectsWhenOperationLimitInWindowIsReached() {
        assertThat(rules.evaluate(new BigDecimal("10.00"), true, 4).decision()).isEqualTo(PaymentStatus.APPROVED);

        FraudRules.Verdict v = rules.evaluate(new BigDecimal("10.00"), true, 5);

        assertThat(v.decision()).isEqualTo(PaymentStatus.REJECTED);
        assertThat(v.reason()).startsWith("VELOCITY");
    }
}
