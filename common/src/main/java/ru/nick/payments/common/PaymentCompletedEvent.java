package ru.nick.payments.common;

import java.time.Instant;
import java.util.UUID;

/**
 * payments.completed: итог платежа (status = APPROVED или REJECTED).
 * ownerId — пользователь-владелец счёта: по нему notification-service отдаёт уведомление только владельцу.
 * Поле добавлено последним; в событиях, отправленных до его появления, оно пустое.
 */
public record PaymentCompletedEvent(UUID eventId, UUID paymentId, String accountId,
                                    PaymentStatus status, String reason, Instant completedAt,
                                    String ownerId) {
}
