package ru.nick.payments.apigateway;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Шлюз целиком: проверка JWT, маршрутизация и лимит запросов в настоящем Redis (Testcontainers).
 * Вместо payment-service заглушка на встроенном HttpServer, она запоминает дошедшие запросы.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "app.auth.dev-tokens.enabled=true",
                "app.rate-limit.replenish-rate=1",
                "app.rate-limit.burst-capacity=3",
                "management.tracing.export.otlp.enabled=false"
        })
// Boot в тестах выключает экспорт спанов, а вместе с ним и пропагацию контекста.
// Включаем трейсинг, но отключаем только OTLP-экспортёр: контекст передаётся, спаны никуда не уходят
@AutoConfigureTracing
@Testcontainers
class GatewayTests {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7"))
            .withExposedPorts(6379);

    static final List<String> DOWNSTREAM_PATHS = new CopyOnWriteArrayList<>();
    static final List<String> DOWNSTREAM_USERS = new CopyOnWriteArrayList<>();
    static final List<String> DOWNSTREAM_TRACEPARENTS = new CopyOnWriteArrayList<>();
    static final HttpServer DOWNSTREAM = startDownstream();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        String downstream = "http://localhost:" + DOWNSTREAM.getAddress().getPort();
        registry.add("app.routes.payment-uri", () -> downstream);
        registry.add("app.routes.notification-uri", () -> downstream);
    }

    @AfterAll
    static void stopDownstream() {
        DOWNSTREAM.stop(0);
    }

    @Value("${local.server.port}")
    int port;

    @Value("${app.jwt.secret}")
    String secret;

    final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void clean() {
        DOWNSTREAM_PATHS.clear();
        DOWNSTREAM_USERS.clear();
        DOWNSTREAM_TRACEPARENTS.clear();
    }

    @Test
    void traceOfClientRequestContinuesToService() throws Exception {
        String traceId = "5b8aa5a2d2c872e8321cf37308d69df2";
        HttpRequest request = HttpRequest.newBuilder(uri("/payments/1"))
                .header("Authorization", "Bearer " + issueToken("user-traced"))
                .header("traceparent", "00-" + traceId + "-051581bf3cb55c13-01")
                .GET().build();

        assertThat(http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);

        // Тот же трейс, но новый спан: шлюз добавил свой участок
        assertThat(DOWNSTREAM_TRACEPARENTS).hasSize(1);
        assertThat(DOWNSTREAM_TRACEPARENTS.get(0)).contains(traceId).doesNotContain("051581bf3cb55c13");
    }

    @Test
    void userFromTokenIsPassedToServiceAndSpoofedHeaderIsReplaced() throws Exception {
        String token = issueToken("user-real");
        HttpRequest request = HttpRequest.newBuilder(uri("/accounts"))
                .header("Authorization", "Bearer " + token)
                .header("X-User-Id", "user-victim")
                .GET().build();

        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(DOWNSTREAM_PATHS).containsExactly("/accounts");
        // Ровно одно значение, и это пользователь из токена, а не присланный клиентом
        assertThat(DOWNSTREAM_USERS).containsExactly("[user-real]");
    }

    @Test
    void healthIsOpenWithoutToken() throws Exception {
        assertThat(get("/actuator/health", null).statusCode()).isEqualTo(200);
    }

    @Test
    void requestWithoutTokenIsRejected() throws Exception {
        assertThat(get("/payments/123", null).statusCode()).isEqualTo(401);
        assertThat(DOWNSTREAM_PATHS).isEmpty();
    }

    @Test
    void tokenSignedWithOtherSecretIsRejected() throws Exception {
        String forged = token("another-secret-of-at-least-32-bytes!!", "user-forged", Instant.now().plusSeconds(600));

        assertThat(get("/payments/123", forged).statusCode()).isEqualTo(401);
        assertThat(DOWNSTREAM_PATHS).isEmpty();
    }

    @Test
    void expiredTokenIsRejected() throws Exception {
        // Валидатор допускает расхождение часов в 60 с, поэтому берём заведомо истёкший токен
        String expired = token(secret, "user-expired", Instant.now().minusSeconds(300));

        assertThat(get("/payments/123", expired).statusCode()).isEqualTo(401);
    }

    @Test
    void validTokenIsRoutedToService() throws Exception {
        String token = issueToken("user-routed");

        HttpResponse<String> payment = get("/payments/123", token);
        HttpResponse<String> notification = get("/notifications/456", token);

        assertThat(payment.statusCode()).isEqualTo(200);
        assertThat(notification.statusCode()).isEqualTo(200);
        assertThat(DOWNSTREAM_PATHS).containsExactly("/payments/123", "/notifications/456");
    }

    @Test
    void rateLimitIsCountedPerUser() throws Exception {
        String greedy = issueToken("user-greedy");
        String other = issueToken("user-other");

        List<Integer> statuses = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            statuses.add(get("/payments/1", greedy).statusCode());
        }

        // Запас 3 запроса, пополнение 1 в секунду: первые проходят, дальше 429
        assertThat(statuses.subList(0, 3)).containsOnly(200);
        assertThat(statuses).contains(429);
        assertThat(get("/payments/1", other).statusCode()).isEqualTo(200);
    }

    private String issueToken(String subject) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(uri("/auth/token"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"subject\":\"" + subject + "\"}"))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        Matcher matcher = Pattern.compile("\"accessToken\"\\s*:\\s*\"([^\"]+)\"").matcher(response.body());
        assertThat(matcher.find()).isTrue();
        return matcher.group(1);
    }

    private static String token(String secret, String subject, Instant expiresAt) {
        var key = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        var encoder = NimbusJwtEncoder.withSecretKey(key).algorithm(MacAlgorithm.HS256).build();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer("payments-platform")
                .subject(subject)
                .issuedAt(expiresAt.minusSeconds(600))
                .expiresAt(expiresAt)
                .build();
        return encoder.encode(JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(), claims))
                .getTokenValue();
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10)).GET();
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private static HttpServer startDownstream() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/", exchange -> {
                DOWNSTREAM_PATHS.add(exchange.getRequestURI().getPath());
                DOWNSTREAM_USERS.add(String.valueOf(exchange.getRequestHeaders().get("X-User-Id")));
                DOWNSTREAM_TRACEPARENTS.add(String.valueOf(exchange.getRequestHeaders().get("traceparent")));
                byte[] body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
