package ru.nick.payments.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** payments.created: платёж принят и ждёт проверки. */
public record PaymentCreatedEvent(UUID eventId, UUID paymentId, String accountId,
                                  BigDecimal amount, String currency, Instant createdAt) {
}
