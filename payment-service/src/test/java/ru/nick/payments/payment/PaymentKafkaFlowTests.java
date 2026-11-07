package ru.nick.payments.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCheckedEvent;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.domain.Account;
import ru.nick.payments.payment.domain.AccountRepository;
import ru.nick.payments.payment.domain.Payment;
import ru.nick.payments.payment.domain.PaymentRepository;
import ru.nick.payments.payment.outbox.OutboxEvent;
import ru.nick.payments.payment.outbox.OutboxEventRepository;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Работа с Kafka: встроенный брокер (KRaft) и реальный PostgreSQL в Testcontainers. */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:tc:postgresql:17:///payment",
                "spring.datasource.username=test",
                "spring.datasource.password=test",
                "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
                "management.tracing.export.otlp.enabled=false",
                "app.outbox.poll-interval-ms=100",
                "app.kafka.retry.initial-interval-ms=100",
                "app.kafka.retry.max-interval-ms=200"
        })
// Boot в тестах выключает экспорт спанов, а вместе с ним и пропагацию контекста.
// Включаем трейсинг, но отключаем только OTLP-экспортёр: контекст передаётся, спаны никуда не уходят
@AutoConfigureTracing
@EmbeddedKafka(
        partitions = Topics.PARTITIONS,
        topics = Topics.PAYMENTS_CHECKED,
        brokerProperties = "auto.create.topics.enable=false",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class PaymentKafkaFlowTests {

    @Value("${local.server.port}")
    int port;

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    @Autowired
    PaymentRepository payments;

    @Autowired
    OutboxEventRepository outbox;

    @Autowired
    AccountRepository accounts;

    static final String USER = "user-" + UUID.randomUUID();

    // Новые счета на каждый тест: в общей тестовой базе могут остаться события других тестов
    String ACC_1;
    String ACC_2;
    String ACC_3;

    final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void clean() {
        outbox.deleteAll();
        payments.deleteAll();
        ACC_1 = accounts.save(Account.openFor(USER)).getId();
        ACC_2 = accounts.save(Account.openFor(USER)).getId();
        ACC_3 = "acc-" + UUID.randomUUID();
    }

    @Test
    void publishesPaymentCreatedToKafkaThroughOutbox() throws Exception {
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CREATED)) {
            HttpResponse<String> response = createPayment(ACC_1);
            assertThat(response.statusCode()).isEqualTo(201);
            Payment payment = paymentOf(ACC_1);

            List<ConsumerRecord<String, String>> records = kafka.awaitByKey(ACC_1, 1, Duration.ofSeconds(20));

            assertThat(records).hasSize(1);
            assertThat(records.get(0).value()).contains(payment.getId().toString());
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(outbox.findAll()).allSatisfy(e -> assertThat(e.getPublishedAt()).isNotNull()));
        }
    }

    @Test
    void appliesFraudDecisionOnceAndPublishesCompleted() throws Exception {
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED)) {
            createPayment(ACC_2);
            Payment payment = paymentOf(ACC_2);

            kafka.send(Topics.PAYMENTS_CHECKED, ACC_2, checked(payment, PaymentStatus.APPROVED));

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(payments.findById(payment.getId()).orElseThrow().getStatus())
                            .isEqualTo(PaymentStatus.APPROVED));
            List<ConsumerRecord<String, String>> completed = kafka.awaitByKey(ACC_2, 1, Duration.ofSeconds(20));
            assertThat(completed).hasSize(1);
            assertThat(completed.get(0).value()).contains(payment.getId().toString()).contains("APPROVED")
                    .contains("\"ownerId\":\"" + USER + "\"");

            // Повторная доставка и противоречивое решение не должны ничего менять
            kafka.send(Topics.PAYMENTS_CHECKED, ACC_2, checked(payment, PaymentStatus.APPROVED));
            kafka.send(Topics.PAYMENTS_CHECKED, ACC_2, checked(payment, PaymentStatus.REJECTED));

            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
                assertThat(payments.findById(payment.getId()).orElseThrow().getStatus())
                        .isEqualTo(PaymentStatus.APPROVED);
                assertThat(completedEventsFor(payment)).hasSize(1);
            });
        }
    }

    // --- Трейсинг: контекст запроса доходит до сообщений, несмотря на outbox ---

    static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    static final String TRACEPARENT = "00-" + TRACE_ID + "-00f067aa0ba902b7-01";

    @Test
    void traceFromHttpRequestContinuesInCreatedEventThroughOutbox() throws Exception {
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CREATED)) {
            assertThat(createPayment(ACC_1, TRACEPARENT).statusCode()).isEqualTo(201);

            List<ConsumerRecord<String, String>> records = kafka.awaitByKey(ACC_1, 1, Duration.ofSeconds(20));

            assertThat(records).hasSize(1);
            assertThat(KafkaTestClient.traceIdOf(records.get(0))).isEqualTo(TRACE_ID);
        }
    }

    @Test
    void traceFromDecisionContinuesInCompletedEventThroughOutbox() throws Exception {
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED)) {
            createPayment(ACC_2);
            Payment payment = paymentOf(ACC_2);

            kafka.send(Topics.PAYMENTS_CHECKED, ACC_2, checked(payment, PaymentStatus.APPROVED),
                    Map.of("traceparent", TRACEPARENT));

            List<ConsumerRecord<String, String>> completed = kafka.awaitByKey(ACC_2, 1, Duration.ofSeconds(20));
            assertThat(completed).hasSize(1);
            assertThat(KafkaTestClient.traceIdOf(completed.get(0))).isEqualTo(TRACE_ID);
        }
    }

    @Test
    void malformedDecisionGoesToDlt() throws Exception {
        try (KafkaTestClient dlt = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED_DLT)) {
            dlt.send(Topics.PAYMENTS_CHECKED, ACC_3, "{not a json");

            List<ConsumerRecord<String, String>> dead = dlt.awaitByKey(ACC_3, 1, Duration.ofSeconds(20));

            assertThat(dead).hasSize(1);
            assertThat(dead.get(0).value()).isEqualTo("{not a json");
            assertThat(new String(dead.get(0).headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(),
                    StandardCharsets.UTF_8)).isEqualTo(Topics.PAYMENTS_CHECKED);
        }
    }

    private List<OutboxEvent> completedEventsFor(Payment payment) {
        return outbox.findAll().stream()
                .filter(e -> e.getTopic().equals(Topics.PAYMENTS_COMPLETED))
                .filter(e -> e.getPayload().contains(payment.getId().toString()))
                .toList();
    }

    private Payment paymentOf(String accountId) {
        return payments.findAll().stream()
                .filter(p -> p.getAccountId().equals(accountId))
                .findFirst().orElseThrow();
    }

    private static String checked(Payment payment, PaymentStatus decision) {
        return EventJson.write(new PaymentCheckedEvent(UUID.randomUUID(), payment.getId(),
                payment.getAccountId(), decision, "test", Instant.now()));
    }

    private HttpResponse<String> createPayment(String accountId) throws Exception {
        return createPayment(accountId, null);
    }

    private HttpResponse<String> createPayment(String accountId, String traceparent) throws Exception {
        String body = "{\"accountId\":\"" + accountId + "\",\"amount\":10.00,\"currency\":\"RUB\"}";
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments"))
                .header("Content-Type", "application/json")
                .header("X-User-Id", USER)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (traceparent != null) {
            request.header("traceparent", traceparent);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}
