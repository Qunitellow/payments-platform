package ru.nick.payments.common;

/** Имена топиков Kafka. Ключ партиции во всех топиках: accountId. */
public final class Topics {
    public static final String PAYMENTS_CREATED = "payments.created";
    public static final String PAYMENTS_CHECKED = "payments.checked";
    public static final String PAYMENTS_COMPLETED = "payments.completed";

    /**
     * Суффикс dead-letter топика. Сюда потребитель кладёт сообщение, которое не смог обработать
     * после всех повторов. В DLT та же партиция, что и в исходном топике, поэтому число партиций совпадает.
     */
    public static final String DLT_SUFFIX = ".DLT";
    public static final String PAYMENTS_CREATED_DLT = PAYMENTS_CREATED + DLT_SUFFIX;
    public static final String PAYMENTS_CHECKED_DLT = PAYMENTS_CHECKED + DLT_SUFFIX;
    public static final String PAYMENTS_COMPLETED_DLT = PAYMENTS_COMPLETED + DLT_SUFFIX;

    /** Число партиций у всех топиков. Топики объявляет каждый сервис, который их использует, поэтому значение общее. */
    public static final int PARTITIONS = 3;

    private Topics() {
    }
}
