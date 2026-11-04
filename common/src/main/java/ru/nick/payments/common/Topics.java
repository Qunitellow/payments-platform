package ru.nick.payments.common;

/** Имена топиков Kafka. Ключ партиции во всех топиках: accountId. */
public final class Topics {
    public static final String PAYMENTS_CREATED = "payments.created";
    public static final String PAYMENTS_CHECKED = "payments.checked";
    public static final String PAYMENTS_COMPLETED = "payments.completed";

    private Topics() {
    }
}
