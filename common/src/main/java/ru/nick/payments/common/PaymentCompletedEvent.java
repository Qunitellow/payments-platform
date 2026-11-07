package ru.nick.payments.common;

import java.time.Instant;
import java.util.UUID;

/** payments.completed: итог платежа (status = APPROVED или REJECTED). */
public record PaymentCompletedEvent(UUID eventId, UUID paymentId, String accountId,
                                    PaymentStatus status, String reason, Instant completedAt) {
}
