package ru.nick.payments.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.domain.Account;
import ru.nick.payments.payment.domain.AccountRepository;
import ru.nick.payments.payment.service.PaymentService;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Публикатор просыпается сразу после коммита события. Опрос выставлен на 10 минут: если событие
 * дошло до Kafka за секунды, его отправило именно пробуждение.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:tc:postgresql:17:///payment",
        "spring.datasource.username=test",
        "spring.datasource.password=test",
        "spring.datasource.driver-class-name=org.testcontainers.jdbc.ContainerDatabaseDriver",
        "app.outbox.poll-interval-ms=600000"
})
@EmbeddedKafka(
        partitions = Topics.PARTITIONS,
        topics = Topics.PAYMENTS_CHECKED,
        brokerProperties = "auto.create.topics.enable=false",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class OutboxWakeUpTests {

    @Value("${spring.kafka.bootstrap-servers}")
    String bootstrapServers;

    @Autowired
    PaymentService payments;

    @Autowired
    AccountRepository accounts;

    @Test
    void eventIsPublishedRightAfterCommitWithoutWaitingForPoll() {
        String user = "user-" + UUID.randomUUID();
        String account = accounts.save(Account.openFor(user)).getId();
        try (KafkaTestClient kafka = new KafkaTestClient(bootstrapServers, Topics.PAYMENTS_CREATED)) {
            payments.create(user, UUID.randomUUID().toString(), account, new BigDecimal("10.00"), "RUB");

            List<ConsumerRecord<String, String>> records = kafka.awaitByKey(account, 1, Duration.ofSeconds(5));

            assertThat(records).hasSize(1);
        }
    }
}
