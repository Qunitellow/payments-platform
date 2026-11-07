package ru.nick.payments.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import ru.nick.payments.common.Topics;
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

    private static final String BODY = """
            {"accountId":"acc-1","amount":150.50,"currency":"RUB"}""";

    @Value("${local.server.port}")
    int port;

    @Autowired
    PaymentRepository repository;

    @Autowired
    OutboxEventRepository outbox;

    final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void clean() {
        outbox.deleteAll();
        repository.deleteAll();
    }

    @Test
    void createsPaymentInPendingStatus() throws Exception {
        HttpResponse<String> r = post(UUID.randomUUID().toString(), BODY);

        assertThat(r.statusCode()).isEqualTo(201);
        assertThat(r.body()).contains("\"status\":\"PENDING\"").contains("\"accountId\":\"acc-1\"");
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void sameKeyAndBodyReturnsSamePaymentWithoutCreatingSecond() throws Exception {
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = post(key, BODY);
        HttpResponse<String> second = post(key, BODY);

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(200);
        assertThat(idOf(second.body())).isEqualTo(idOf(first.body()));
        assertThat(repository.count()).isEqualTo(1);
        assertThat(outbox.count()).isEqualTo(1);
    }

    @Test
    void sameKeyWithDifferentBodyIsConflict() throws Exception {
        String key = UUID.randomUUID().toString();
        post(key, BODY);

        HttpResponse<String> r = post(key, """
                {"accountId":"acc-1","amount":999.00,"currency":"RUB"}""");

        assertThat(r.statusCode()).isEqualTo(409);
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void writesOutboxEventInSamePaymentTransaction() throws Exception {
        HttpResponse<String> r = post(UUID.randomUUID().toString(), BODY);

        assertThat(r.statusCode()).isEqualTo(201);
        List<OutboxEvent> events = outbox.findAll();
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getTopic()).isEqualTo(Topics.PAYMENTS_CREATED);
        assertThat(events.get(0).getMessageKey()).isEqualTo("acc-1");
        assertThat(events.get(0).getPayload()).contains(idOf(r.body()));
        assertThat(events.get(0).getPublishedAt()).isNull();
    }

    @Test
    void invalidBodyIsRejected() throws Exception {
        HttpResponse<String> r = post(UUID.randomUUID().toString(), """
                {"accountId":"acc-1","amount":-5,"currency":"rub"}""");

        assertThat(r.statusCode()).isEqualTo(400);
        assertThat(repository.count()).isZero();
    }

    @Test
    void missingIdempotencyKeyIsRejected() throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(BODY)).build();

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
                tasks.add(() -> post(key, BODY));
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

    private HttpResponse<String> post(String key, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments"))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", key)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static String idOf(String json) {
        int i = json.indexOf("\"id\":\"") + 6;
        return json.substring(i, json.indexOf('"', i));
    }
}
