package ru.nick.payments.e2e;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Вся платформа в контейнерах, как в Kubernetes: PostgreSQL, Kafka, Redis и четыре сервиса из образов,
 * собранных по deploy/docker/Dockerfile из jar текущей сборки. Снаружи открыт только шлюз.
 * Поднимается один раз на все тесты класса.
 */
final class Platform {

    private static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    private static final Duration STARTUP = Duration.ofMinutes(4);
    // Без лимита памяти контейнера куча JVM считалась бы от памяти хоста
    private static final String JAVA_OPTS = "-Xmx256m -XX:+ExitOnOutOfMemoryError -XX:TieredStopAtLevel=1";

    final Network network = Network.newNetwork();

    final GenericContainer<?> postgres = new GenericContainer<>("postgres:17")
            .withNetwork(network).withNetworkAliases("postgres")
            .withEnv(Map.of("POSTGRES_USER", "payments", "POSTGRES_PASSWORD", "payments", "POSTGRES_DB", "payments"))
            .withCopyFileToContainer(MountableFile.forHostPath(ROOT.resolve("deploy/compose/init-db.sql")),
                    "/docker-entrypoint-initdb.d/init-db.sql")
            // Скрипт инициализации перезапускает сервер: готов после второго сообщения
            .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2))
            .withStartupTimeout(STARTUP);

    final GenericContainer<?> kafka = new GenericContainer<>("apache/kafka:4.0.0")
            .withNetwork(network).withNetworkAliases("kafka")
            .withEnv(Map.ofEntries(
                    Map.entry("KAFKA_NODE_ID", "1"),
                    Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                    Map.entry("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093"),
                    Map.entry("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://kafka:9092"),
                    Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                    Map.entry("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"),
                    Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                    Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
                    // Как в compose и kind: топики создают сами сервисы
                    Map.entry("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")))
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
            .withStartupTimeout(STARTUP);

    final GenericContainer<?> redis = new GenericContainer<>("redis:7")
            .withNetwork(network).withNetworkAliases("redis")
            .waitingFor(Wait.forListeningPort());

    final GenericContainer<?> paymentService = service("payment-service", 8081, Map.of(
            "SPRING_DATASOURCE_URL", "jdbc:postgresql://postgres:5432/payment"));

    final GenericContainer<?> fraudService = service("fraud-service", 8082, Map.of(
            "SPRING_DATASOURCE_URL", "jdbc:postgresql://postgres:5432/fraud"));

    final GenericContainer<?> notificationService = service("notification-service", 8083, Map.of(
            "SPRING_DATASOURCE_URL", "jdbc:postgresql://postgres:5432/notification"));

    final GenericContainer<?> gateway = service("api-gateway", 8080, Map.of(
            "SPRING_DATA_REDIS_HOST", "redis",
            "APP_ROUTES_PAYMENTURI", "http://payment-service:8081",
            "APP_ROUTES_NOTIFICATIONURI", "http://notification-service:8083",
            // Тест получает токены у шлюза, как при локальной проверке
            "APP_AUTH_DEVTOKENS_ENABLED", "true"));

    void start() {
        Startables.deepStart(Stream.of(postgres, kafka, redis)).join();
        Startables.deepStart(Stream.of(paymentService, fraudService, notificationService, gateway)).join();
    }

    void stop() {
        Stream.of(gateway, notificationService, fraudService, paymentService, redis, kafka, postgres)
                .forEach(GenericContainer::stop);
        network.close();
    }

    String gatewayUrl() {
        return "http://" + gateway.getHost() + ":" + gateway.getMappedPort(8080);
    }

    private GenericContainer<?> service(String name, int port, Map<String, String> env) {
        Path jar = ROOT.resolve(name + "/target/" + name + "-0.1.0-SNAPSHOT.jar");
        if (!Files.exists(jar)) {
            throw new IllegalStateException("Нет " + jar + ": сначала соберите сервисы (mvn package)");
        }
        // В контекст сборки образа кладём только Dockerfile и jar сервиса
        ImageFromDockerfile image = new ImageFromDockerfile("payments-e2e/" + name, false)
                .withFileFromPath("Dockerfile", ROOT.resolve("deploy/docker/Dockerfile"))
                .withFileFromPath(name + "/target/" + jar.getFileName(), jar)
                .withBuildArg("SERVICE", name);
        return new GenericContainer<>(image)
                .withNetwork(network).withNetworkAliases(name)
                .withEnv(env)
                .withEnv("SPRING_DATASOURCE_PASSWORD", "payments")
                .withEnv("SPRING_KAFKA_BOOTSTRAPSERVERS", "kafka:9092")
                .withEnv("MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED", "true")
                .withEnv("MANAGEMENT_TRACING_EXPORT_OTLP_ENABLED", "false")
                .withEnv("JAVA_TOOL_OPTIONS", JAVA_OPTS)
                .withExposedPorts(port)
                .waitingFor(Wait.forHttp("/actuator/health/readiness").forPort(port).withStartupTimeout(STARTUP));
    }
}
