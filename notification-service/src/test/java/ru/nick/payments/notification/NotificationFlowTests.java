package ru.nick.payments.notification;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCompletedEvent;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.common.Topics;
import ru.nick.payments.notification.domain.Notification;
import ru.nick.payments.notification.domain.NotificationRepository;
import ru.nick.payments.notification.service.NotificationSender;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Приём payments.completed: журнал уведомлений, идемпотентность, повторы и DLT.
 * Брокер встроенный, с выключенным автосозданием топиков, как в compose. БД: настоящий PostgreSQL.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.datasource.url=jdbc:tc:postgresql:17:///notification",
        "spring.datasource.username=test",
        "spring.datasource.password=test",
        "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
        "app.kafka.retry.max-retries=3",
        "app.kafka.retry.initial-interval-ms=100",
        "app.kafka.retry.max-interval-ms=200"
})
@EmbeddedKafka(
        partitions = Topics.PARTITIONS,
        topics = Topics.PAYMENTS_COMPLETED,
        brokerProperties = "auto.create.topics.enable=false",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class NotificationFlowTests {

    private static final Duration WAIT = Duration.ofSeconds(25);

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    @Autowired
    NotificationRepository notifications;

    @MockitoSpyBean
    NotificationSender sender;

    @Value("${local.server.port}")
    int port;

    final HttpClient http = HttpClient.newHttpClient();

    @Test
    void onlyOwnerCanReadNotification() throws Exception {
        String account = account();
        PaymentCompletedEvent event = completed(account, PaymentStatus.APPROVED, "OK");
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(event));
            awaitNotification(event.paymentId());
        }
        String path = "/notifications/" + event.paymentId();

        assertThat(get(path, event.ownerId()).statusCode()).isEqualTo(200);
        assertThat(get(path, "user-" + UUID.randomUUID()).statusCode()).isEqualTo(404);
        assertThat(get(path, null).statusCode()).isEqualTo(401);
    }

    private HttpResponse<String> get(String path, String userId) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET();
        if (userId != null) {
            request.header("X-User-Id", userId);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void recordsNotificationForApprovedAndRejectedPayments() throws Exception {
        String account = account();
        PaymentCompletedEvent approved = completed(account, PaymentStatus.APPROVED, "OK");
        PaymentCompletedEvent rejected = completed(account, PaymentStatus.REJECTED, "VELOCITY: лимит");
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(approved));
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(rejected));

            Notification first = awaitNotification(approved.paymentId());
            Notification second = awaitNotification(rejected.paymentId());

            assertThat(first.getStatus()).isEqualTo(PaymentStatus.APPROVED);
            assertThat(first.getMessage()).contains("одобрен");
            assertThat(second.getStatus()).isEqualTo(PaymentStatus.REJECTED);
            assertThat(second.getMessage()).contains("отклонён").contains("VELOCITY");
        }
    }

    @Test
    void redeliveredEventDoesNotSendSecondNotification() throws Exception {
        String account = account();
        PaymentCompletedEvent event = completed(account, PaymentStatus.APPROVED, "OK");
        PaymentCompletedEvent marker = completed(account, PaymentStatus.APPROVED, "OK");
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(event));
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(event));
            // Тот же ключ, значит та же партиция: когда обработан маркер, обработаны и оба дубля
            kafka.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(marker));

            awaitNotification(marker.paymentId());

            assertThat(notificationsOf(account)).hasSize(2);
            verify(sender, times(2)).send(eq(account), anyString());
        }
    }

    @Test
    void transientSendFailureIsRetriedAndDoesNotReachDlt() throws Exception {
        String account = account();
        doThrow(new IllegalStateException("канал недоступен"))
                .doThrow(new IllegalStateException("канал недоступен"))
                .doCallRealMethod()
                .when(sender).send(eq(account), anyString());
        PaymentCompletedEvent event = completed(account, PaymentStatus.APPROVED, "OK");
        try (KafkaTestClient dlt = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            dlt.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(event));

            awaitNotification(event.paymentId());

            verify(sender, times(3)).send(eq(account), anyString());
            assertThat(notificationsOf(account)).hasSize(1);
            assertThat(dlt.awaitByKey(account, 1, Duration.ofSeconds(2))).isEmpty();
        }
    }

    @Test
    void permanentFailureGoesToDltAfterRetries() throws Exception {
        String account = account();
        doThrow(new IllegalStateException("канал недоступен")).when(sender).send(eq(account), anyString());
        PaymentCompletedEvent event = completed(account, PaymentStatus.APPROVED, "OK");
        try (KafkaTestClient dlt = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            dlt.send(Topics.PAYMENTS_COMPLETED, account, EventJson.write(event));

            List<ConsumerRecord<String, String>> dead = dlt.awaitByKey(account, 1, WAIT);

            assertThat(dead).hasSize(1);
            assertThat(dead.get(0).value()).isEqualTo(EventJson.write(event));
            assertThat(header(dead.get(0), KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(Topics.PAYMENTS_COMPLETED);
            assertThat(header(dead.get(0), KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN))
                    .isEqualTo(IllegalStateException.class.getName());
            // Первая попытка и три повтора
            verify(sender, times(4)).send(eq(account), anyString());
            assertThat(notificationsOf(account)).isEmpty();
        }
    }

    @Test
    void malformedMessageGoesToDltWithoutRetries() throws Exception {
        String account = account();
        try (KafkaTestClient dlt = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_COMPLETED_DLT)) {
            dlt.send(Topics.PAYMENTS_COMPLETED, account, "{not a json");

            List<ConsumerRecord<String, String>> dead = dlt.awaitByKey(account, 1, WAIT);

            assertThat(dead).hasSize(1);
            assertThat(dead.get(0).value()).isEqualTo("{not a json");
            assertThat(header(dead.get(0), KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN)).startsWith("tools.jackson");
            verify(sender, never()).send(eq(account), anyString());
        }
    }

    private Notification awaitNotification(UUID paymentId) {
        return await().atMost(WAIT).until(() -> notifications.findByPaymentId(paymentId).orElse(null),
                n -> n != null);
    }

    private List<Notification> notificationsOf(String account) {
        return notifications.findAll().stream().filter(n -> n.getAccountId().equals(account)).toList();
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static PaymentCompletedEvent completed(String account, PaymentStatus status, String reason) {
        return new PaymentCompletedEvent(UUID.randomUUID(), UUID.randomUUID(), account, status, reason, Instant.now(),
                "owner-of-" + account);
    }

    private static String account() {
        return "acc-" + UUID.randomUUID();
    }
}
