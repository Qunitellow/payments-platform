package ru.nick.payments.notification.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import ru.nick.payments.common.PaymentStatus;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Запись журнала отправок. Одна на платёж: payment_id уникален. */
@Entity
@Table(name = "notifications")
public class Notification {

    @Id
    private UUID id;

    @Column(name = "payment_id", nullable = false, updatable = false)
    private UUID paymentId;

    @Column(name = "account_id", nullable = false, updatable = false)
    private String accountId;

    /** Владелец счёта. Пусто у уведомлений из событий, отправленных до появления владельцев. */
    @Column(name = "owner_id", updatable = false)
    private String ownerId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, updatable = false, length = 16)
    private PaymentStatus status;

    @Column(nullable = false, updatable = false, length = 512)
    private String message;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected Notification() {
    }

    public Notification(UUID paymentId, String ownerId, String accountId, PaymentStatus status, String message) {
        this.id = UUID.randomUUID();
        this.paymentId = paymentId;
        this.ownerId = ownerId;
        this.accountId = accountId;
        this.status = status;
        this.message = message;
        this.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    public UUID getId() { return id; }
    public UUID getPaymentId() { return paymentId; }
    public String getAccountId() { return accountId; }
    public String getOwnerId() { return ownerId; }
    public PaymentStatus getStatus() { return status; }
    public String getMessage() { return message; }
    public Instant getCreatedAt() { return createdAt; }
}
