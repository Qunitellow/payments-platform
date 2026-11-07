package ru.nick.payments.payment.service;

/** Тот же Idempotency-Key использован с другим телом запроса. */
public class IdempotencyConflictException extends RuntimeException {
    public IdempotencyConflictException(String key) {
        super("Idempotency-Key '" + key + "' уже использован с другими параметрами платежа");
    }
}
