package ru.nick.payments.fraud;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;
import ru.nick.payments.common.EventJson;
import ru.nick.payments.common.PaymentCheckedEvent;
import ru.nick.payments.common.PaymentCreatedEvent;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.common.Topics;
import ru.nick.payments.fraud.domain.FraudDecisionRepository;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Читает payments.created из встроенного Kafka и проверяет payments.checked. БД: настоящий PostgreSQL. */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:tc:postgresql:17:///fraud",
        "spring.datasource.username=test",
        "spring.datasource.password=test",
        "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
                "management.tracing.export.otlp.enabled=false",
        "app.kafka.retry.initial-interval-ms=100",
        "app.kafka.retry.max-interval-ms=200"
})
// Boot в тестах выключает экспорт спанов, а вместе с ним и пропагацию контекста.
// Включаем трейсинг, но отключаем только OTLP-экспортёр: контекст передаётся, спаны никуда не уходят
@AutoConfigureTracing
@EmbeddedKafka(
        partitions = Topics.PARTITIONS,
        topics = Topics.PAYMENTS_CREATED,
        brokerProperties = "auto.create.topics.enable=false",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class FraudFlowTests {

    private static final Duration WAIT = Duration.ofSeconds(25);

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    @Autowired
    FraudDecisionRepository decisions;

    @Test
    void approvesSmallPaymentFromNewAccount() throws Exception {
        String account = account();
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED)) {
            kafka.send(Topics.PAYMENTS_CREATED, account, created(account, "100.00").json());

            PaymentCheckedEvent result = checked(kafka.awaitByKey(account, 1, WAIT)).get(0);

            assertThat(result.decision()).isEqualTo(PaymentStatus.APPROVED);
            assertThat(result.accountId()).isEqualTo(account);
        }
    }

    @Test
    void rejectsLargePaymentFromNewAccount() throws Exception {
        String account = account();
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED)) {
            kafka.send(Topics.PAYMENTS_CREATED, account, created(account, "600000.00").json());

            PaymentCheckedEvent result = checked(kafka.awaitByKey(account, 1, WAIT)).get(0);

            assertThat(result.decision()).isEqualTo(PaymentStatus.REJECTED);
            assertThat(result.reason()).startsWith("NEW_ACCOUNT_LIMIT");
        }
    }

    @Test
    void rejectsSixthPaymentWithinWindow() throws Exception {
        String account = account();
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED)) {
            for (int i = 0; i < 6; i++) {
                kafka.send(Topics.PAYMENTS_CREATED, account, created(account, "10.00").json());
            }

            List<PaymentCheckedEvent> results = checked(kafka.awaitByKey(account, 6, WAIT));

            assertThat(results).hasSize(6);
            assertThat(results.subList(0, 5)).allSatisfy(r -> assertThat(r.decision()).isEqualTo(PaymentStatus.APPROVED));
            assertThat(results.get(5).decision()).isEqualTo(PaymentStatus.REJECTED);
            assertThat(results.get(5).reason()).startsWith("VELOCITY");
        }
    }

    @Test
    void redeliveredEventGivesSameDecisionAndNoSecondRecord() throws Exception {
        String account = account();
        Created event = created(account, "100.00");
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED)) {
            kafka.send(Topics.PAYMENTS_CREATED, account, event.json());
            kafka.send(Topics.PAYMENTS_CREATED, account, event.json());

            List<PaymentCheckedEvent> results = checked(kafka.awaitByKey(account, 2, WAIT));

            assertThat(results).hasSize(2);
            assertThat(results.get(1).eventId()).isEqualTo(results.get(0).eventId());
            assertThat(results.get(1).decision()).isEqualTo(results.get(0).decision());
            assertThat(decisions.findAll().stream()
                    .filter(d -> d.getPaymentId().equals(event.paymentId()))).hasSize(1);
        }
    }

    @Test
    void decisionContinuesTraceOfIncomingEvent() throws Exception {
        String traceId = "0af7651916cd43dd8448eb211c80319c";
        String account = account();
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CHECKED)) {
            kafka.send(Topics.PAYMENTS_CREATED, account, created(account, "100.00").json(),
                    Map.of("traceparent", "00-" + traceId + "-b7ad6b7169203331-01"));

            List<ConsumerRecord<String, String>> checked = kafka.awaitByKey(account, 1, WAIT);

            assertThat(checked).hasSize(1);
            assertThat(KafkaTestClient.traceIdOf(checked.get(0))).isEqualTo(traceId);
        }
    }

    @Test
    void malformedEventGoesToDlt() throws Exception {
        String account = account();
        try (KafkaTestClient dlt = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CREATED_DLT)) {
            dlt.send(Topics.PAYMENTS_CREATED, account, "{not a json");

            List<ConsumerRecord<String, String>> dead = dlt.awaitByKey(account, 1, WAIT);

            assertThat(dead).hasSize(1);
            assertThat(dead.get(0).value()).isEqualTo("{not a json");
            assertThat(new String(dead.get(0).headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(),
                    StandardCharsets.UTF_8)).isEqualTo(Topics.PAYMENTS_CREATED);
        }
    }

    private record Created(UUID paymentId, String json) {
    }

    private static Created created(String account, String amount) {
        UUID paymentId = UUID.randomUUID();
        String json = EventJson.write(new PaymentCreatedEvent(UUID.randomUUID(), paymentId, account,
                new BigDecimal(amount), "RUB", Instant.now()));
        return new Created(paymentId, json);
    }

    private static List<PaymentCheckedEvent> checked(List<ConsumerRecord<String, String>> records) {
        List<PaymentCheckedEvent> events = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            events.add(EventJson.read(record.value(), PaymentCheckedEvent.class));
        }
        return events;
    }

    private static String account() {
        return "acc-" + UUID.randomUUID();
    }
}
