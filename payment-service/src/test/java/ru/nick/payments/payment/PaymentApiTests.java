package ru.nick.payments.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.domain.Account;
import ru.nick.payments.payment.domain.AccountRepository;
import ru.nick.payments.payment.domain.PaymentRepository;
import ru.nick.payments.payment.outbox.OutboxEvent;
import ru.nick.payments.payment.outbox.OutboxEventRepository;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/** Интеграционные тесты на реальном PostgreSQL (Testcontainers, нужен запущенный Docker). */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:tc:postgresql:17:///payment",
                "spring.datasource.username=test",
                "spring.datasource.password=test",
                "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
                // Эти тесты проверяют только REST и БД, Kafka здесь не нужна
                "app.outbox.publisher.enabled=false",
                "spring.kafka.listener.auto-startup=false",
                "spring.kafka.admin.auto-create=false"
        })
class PaymentApiTests {

    @Value("${local.server.port}")
    int port;

    @Autowired
    PaymentRepository repository;

    @Autowired
    AccountRepository accounts;

    @Autowired
    OutboxEventRepository outbox;

    final HttpClient http = HttpClient.newHttpClient();

    /** Пользователь и его счёт: свои на каждый тест. */
    String user;
    String account;
    String body;

    @BeforeEach
    void setUp() {
        outbox.deleteAll();
        repository.deleteAll();
        user = "user-" + UUID.randomUUID();
        account = accounts.save(Account.openFor(user)).getId();
        body = body(account, "150.50");
    }

    @Test
    void createsPaymentInPendingStatus() throws Exception {
        HttpResponse<String> r = post(user, UUID.randomUUID().toString(), body);

        assertThat(r.statusCode()).isEqualTo(201);
        assertThat(r.body()).contains("\"status\":\"PENDING\"").contains("\"accountId\":\"" + account + "\"");
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void sameKeyAndBodyReturnsSamePaymentWithoutCreatingSecond() throws Exception {
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = post(user, key, body);
        HttpResponse<String> second = post(user, key, body);

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(200);
        assertThat(idOf(second.body())).isEqualTo(idOf(first.body()));
        assertThat(repository.count()).isEqualTo(1);
        assertThat(outbox.count()).isEqualTo(1);
    }

    @Test
    void sameKeyWithDifferentBodyIsConflict() throws Exception {
        String key = UUID.randomUUID().toString();
        post(user, key, body);

        HttpResponse<String> r = post(user, key, body(account, "999.00"));

        assertThat(r.statusCode()).isEqualTo(409);
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void writesOutboxEventInSamePaymentTransaction() throws Exception {
        HttpResponse<String> r = post(user, UUID.randomUUID().toString(), body);

        assertThat(r.statusCode()).isEqualTo(201);
        List<OutboxEvent> events = outbox.findAll();
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getTopic()).isEqualTo(Topics.PAYMENTS_CREATED);
        assertThat(events.get(0).getMessageKey()).isEqualTo(account);
        assertThat(events.get(0).getPayload()).contains(idOf(r.body()));
        assertThat(events.get(0).getPublishedAt()).isNull();
    }

    @Test
    void invalidBodyIsRejected() throws Exception {
        HttpResponse<String> r = post(user, UUID.randomUUID().toString(), """
                {"accountId":"%s","amount":-5,"currency":"rub"}""".formatted(account));

        assertThat(r.statusCode()).isEqualTo(400);
        assertThat(repository.count()).isZero();
    }

    @Test
    void missingIdempotencyKeyIsRejected() throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri("/payments"))
                .header("Content-Type", "application/json")
                .header("X-User-Id", user)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();

        assertThat(http.send(req, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(400);
    }

    @Test
    void parallelRequestsWithSameKeyCreateExactlyOnePayment() throws Exception {
        String key = UUID.randomUUID().toString();
        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<HttpResponse<String>>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> post(user, key, body));
            }
            List<Integer> statuses = new ArrayList<>();
            for (Future<HttpResponse<String>> f : pool.invokeAll(tasks)) {
                statuses.add(f.get().statusCode());
            }

            assertThat(statuses).filteredOn(s -> s == 201).hasSize(1);
            assertThat(statuses).filteredOn(s -> s == 200).hasSize(threads - 1);
            assertThat(repository.count()).isEqualTo(1);
            assertThat(outbox.count()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    // --- Авторизация: платить и смотреть можно только своё ---

    @Test
    void payingFromSomeoneElsesAccountIsForbidden() throws Exception {
        String stranger = "user-" + UUID.randomUUID();

        HttpResponse<String> r = post(stranger, UUID.randomUUID().toString(), body);

        assertThat(r.statusCode()).isEqualTo(403);
        assertThat(repository.count()).isZero();
        assertThat(outbox.count()).isZero();
    }

    @Test
    void payingFromUnknownAccountIsForbiddenTheSameWay() throws Exception {
        HttpResponse<String> r = post(user, UUID.randomUUID().toString(), body("acc-does-not-exist", "10.00"));

        assertThat(r.statusCode()).isEqualTo(403);
        assertThat(repository.count()).isZero();
    }

    @Test
    void ownerSeesPaymentAndOthersGetNotFound() throws Exception {
        String id = idOf(post(user, UUID.randomUUID().toString(), body).body());

        assertThat(get(user, "/payments/" + id).statusCode()).isEqualTo(200);
        assertThat(get("user-" + UUID.randomUUID(), "/payments/" + id).statusCode()).isEqualTo(404);
    }

    @Test
    void requestWithoutUserIsUnauthorized() throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri("/payments"))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();

        assertThat(http.send(req, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);
        assertThat(repository.count()).isZero();
    }

    @Test
    void userOpensAccountAndSeesOnlyOwnAccounts() throws Exception {
        HttpRequest open = HttpRequest.newBuilder(uri("/accounts"))
                .header("X-User-Id", user)
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        HttpResponse<String> opened = http.send(open, HttpResponse.BodyHandlers.ofString());

        assertThat(opened.statusCode()).isEqualTo(201);
        String newAccount = idOf(opened.body());
        assertThat(get(user, "/accounts").body()).contains(account).contains(newAccount);
        assertThat(get("user-" + UUID.randomUUID(), "/accounts").body()).isEqualTo("[]");
    }

    private HttpResponse<String> post(String userId, String key, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri("/payments"))
                .header("Content-Type", "application/json")
                .header("X-User-Id", userId)
                .header("Idempotency-Key", key)
                .POST(HttpRequest.BodyPublishers.ofString(json)).build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String userId, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri(path)).header("X-User-Id", userId).GET().build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private static String body(String accountId, String amount) {
        return """
                {"accountId":"%s","amount":%s,"currency":"RUB"}""".formatted(accountId, amount);
    }

    private static String idOf(String json) {
        int i = json.indexOf("\"id\":\"") + 6;
        return json.substring(i, json.indexOf('"', i));
    }
}
