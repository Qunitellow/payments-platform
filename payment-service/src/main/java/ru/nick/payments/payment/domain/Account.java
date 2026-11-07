package ru.nick.payments.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Счёт пользователя. Владелец задаётся при создании и не меняется. */
@Entity
@Table(name = "accounts")
public class Account {

    @Id
    private String id;

    @Column(name = "owner_id", nullable = false, updatable = false)
    private String ownerId;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected Account() {
    }

    /** Номер счёта выдаёт сервер, клиент его не выбирает. */
    public static Account openFor(String ownerId) {
        Account account = new Account();
        account.id = "acc-" + UUID.randomUUID();
        account.ownerId = ownerId;
        account.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return account;
    }

    public String getId() { return id; }
    public String getOwnerId() { return ownerId; }
    public Instant getCreatedAt() { return createdAt; }
}
