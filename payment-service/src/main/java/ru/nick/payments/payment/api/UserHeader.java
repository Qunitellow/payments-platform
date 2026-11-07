package ru.nick.payments.payment.api;

/**
 * Заголовок с пользователем, которого аутентифицировал шлюз (claim sub из JWT). Шлюз ставит его сам
 * и затирает значение, пришедшее от клиента. Сервис доверяет заголовку, поэтому должен быть доступен
 * только через шлюз (в Kubernetes это NetworkPolicy или mTLS в service mesh).
 */
public final class UserHeader {

    public static final String NAME = "X-User-Id";

    private UserHeader() {
    }
}
