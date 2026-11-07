package ru.nick.payments.common;

import java.time.Instant;
import java.util.UUID;

/** payments.checked: решение антифрода (decision = APPROVED или REJECTED). */
public record PaymentCheckedEvent(UUID eventId, UUID paymentId, String accountId,
                                  PaymentStatus decision, String reason, Instant checkedAt) {
}
