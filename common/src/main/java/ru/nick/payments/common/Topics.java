package ru.nick.payments.common;

/** Имена топиков Kafka. Ключ партиции во всех топиках: accountId. */
public final class Topics {
    public static final String PAYMENTS_CREATED = "payments.created";
    public static final String PAYMENTS_CHECKED = "payments.checked";
    public static final String PAYMENTS_COMPLETED = "payments.completed";

    /** Число партиций у всех топиков. Топики объявляет каждый сервис, который их использует, поэтому значение общее. */
    public static final int PARTITIONS = 3;

    private Topics() {
    }
}
