package ru.nick.payments.payment.api;

import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.payment.domain.Payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentResponse(UUID id, String accountId, BigDecimal amount, String currency,
                              PaymentStatus status, Instant createdAt) {

    public static PaymentResponse from(Payment p) {
        return new PaymentResponse(p.getId(), p.getAccountId(), p.getAmount(), p.getCurrency(),
                p.getStatus(), p.getCreatedAt());
    }
}
