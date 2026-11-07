package ru.nick.payments.e2e;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Сквозной сценарий: клиент работает только со шлюзом, как настоящий. Платёж проходит весь путь:
 * шлюз (JWT, лимиты) → payment-service (outbox) → Kafka → fraud-service → Kafka → payment-service
 * → Kafka → notification-service. Проверяется результат, видимый клиенту: статус платежа и уведомление.
 * Ловит ошибки на стыках, которые не видят тесты отдельных сервисов: адреса, маршруты, топики,
 * формат событий, заголовок пользователя.
 */
class PaymentFlowE2ETests {

    private static final Duration DECISION = Duration.ofSeconds(30);
    private static final Platform PLATFORM = new Platform();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeAll
    static void start() {
        PLATFORM.start();
    }

    @AfterAll
    static void stop() {
        PLATFORM.stop();
    }

    @Test
    void approvedPaymentGoesAllTheWayToNotification() throws Exception {
        Client alice = Client.login("alice-" + UUID.randomUUID());
        String account = alice.openAccount();

        HttpResponse<String> created = alice.pay(account, "150.50", UUID.randomUUID().toString());

        assertThat(created.statusCode()).isEqualTo(201);
        assertThat(JsonPath.<String>read(created.body(), "$.status")).isEqualTo("PENDING");
        String paymentId = JsonPath.read(created.body(), "$.id");
        assertThat(alice.awaitDecision(paymentId)).isEqualTo("APPROVED");
        assertThat(alice.awaitNotification(paymentId)).contains("одобрен");
    }

    @Test
    void largePaymentFromNewAccountIsRejectedWithReason() throws Exception {
        Client bob = Client.login("bob-" + UUID.randomUUID());
        String account = bob.openAccount();

        String paymentId = JsonPath.read(bob.pay(account, "600000.00", UUID.randomUUID().toString()).body(), "$.id");

        assertThat(bob.awaitDecision(paymentId)).isEqualTo("REJECTED");
        assertThat(bob.awaitNotification(paymentId)).contains("отклонён").contains("NEW_ACCOUNT_LIMIT");
    }

    @Test
    void sixthPaymentFromOneAccountWithinMinuteIsRejected() throws Exception {
        Client carol = Client.login("carol-" + UUID.randomUUID());
        String account = carol.openAccount();

        List<String> decisions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            String id = JsonPath.read(carol.pay(account, "10.00", UUID.randomUUID().toString()).body(), "$.id");
            decisions.add(carol.awaitDecision(id));
        }

        assertThat(decisions.subList(0, 5)).containsOnly("APPROVED");
        assertThat(decisions.get(5)).isEqualTo("REJECTED");
    }

    @Test
    void retryWithSameIdempotencyKeyReturnsSamePayment() throws Exception {
        Client dave = Client.login("dave-" + UUID.randomUUID());
        String account = dave.openAccount();
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = dave.pay(account, "42.00", key);
        HttpResponse<String> retry = dave.pay(account, "42.00", key);

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(retry.statusCode()).isEqualTo(200);
        String id = JsonPath.read(first.body(), "$.id");
        assertThat(JsonPath.<String>read(retry.body(), "$.id")).isEqualTo(id);
        assertThat(dave.awaitDecision(id)).isEqualTo("APPROVED");
        assertThat(dave.awaitNotification(id)).contains("одобрен");
    }

    @Test
    void usersCannotUseOrSeeEachOthersData() throws Exception {
        Client owner = Client.login("owner-" + UUID.randomUUID());
        Client stranger = Client.login("stranger-" + UUID.randomUUID());
        String account = owner.openAccount();
        String id = JsonPath.read(owner.pay(account, "15.00", UUID.randomUUID().toString()).body(), "$.id");
        owner.awaitNotification(id);

        assertThat(stranger.pay(account, "15.00", UUID.randomUUID().toString()).statusCode()).isEqualTo(403);
        assertThat(stranger.get("/payments/" + id).statusCode()).isEqualTo(404);
        assertThat(stranger.get("/notifications/" + id).statusCode()).isEqualTo(404);
        assertThat(Client.anonymous().get("/payments/" + id).statusCode()).isEqualTo(401);
    }

    /** Клиент шлюза от имени одного пользователя. */
    private record Client(String token) {

        static Client login(String user) throws Exception {
            HttpRequest request = HttpRequest.newBuilder(uri("/auth/token"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"subject\":\"" + user + "\"}")).build();
            HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            return new Client(JsonPath.read(response.body(), "$.accessToken"));
        }

        static Client anonymous() {
            return new Client(null);
        }

        String openAccount() throws Exception {
            HttpResponse<String> response = send(builder("/accounts").POST(HttpRequest.BodyPublishers.noBody()));
            assertThat(response.statusCode()).isEqualTo(201);
            return JsonPath.read(response.body(), "$.id");
        }

        HttpResponse<String> pay(String account, String amount, String idempotencyKey) throws Exception {
            String body = "{\"accountId\":\"%s\",\"amount\":%s,\"currency\":\"RUB\"}".formatted(account, amount);
            return send(builder("/payments")
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", idempotencyKey)
                    .POST(HttpRequest.BodyPublishers.ofString(body)));
        }

        HttpResponse<String> get(String path) throws Exception {
            return send(builder(path).GET());
        }

        /** Ждёт, пока антифрод примет решение, и возвращает итоговый статус. */
        String awaitDecision(String paymentId) {
            return await().atMost(DECISION).pollInterval(Duration.ofMillis(200))
                    .until(() -> JsonPath.<String>read(get("/payments/" + paymentId).body(), "$.status"),
                            status -> !"PENDING".equals(status));
        }

        /** Ждёт уведомление по платежу и возвращает его текст. */
        String awaitNotification(String paymentId) {
            return await().atMost(DECISION).pollInterval(Duration.ofMillis(200))
                    .until(() -> {
                        HttpResponse<String> r = get("/notifications/" + paymentId);
                        return r.statusCode() == 200 ? JsonPath.<String>read(r.body(), "$.message") : null;
                    }, message -> message != null);
        }

        private HttpRequest.Builder builder(String path) {
            HttpRequest.Builder builder = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10));
            return token == null ? builder : builder.header("Authorization", "Bearer " + token);
        }

        private HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
            return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }

        private static URI uri(String path) {
            return URI.create(PLATFORM.gatewayUrl() + path);
        }
    }
}
