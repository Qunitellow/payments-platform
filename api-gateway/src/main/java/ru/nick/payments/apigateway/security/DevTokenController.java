package ru.nick.payments.apigateway.security;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import javax.crypto.SecretKey;
import java.time.Instant;

/**
 * Выдаёт JWT для локальной проверки вместо настоящего сервера авторизации. Любой желающий получает
 * токен на любого пользователя, поэтому эндпоинт включается только явно (профиль local).
 */
@RestController
@ConditionalOnProperty(name = "app.auth.dev-tokens.enabled", havingValue = "true")
public class DevTokenController {

    public record TokenRequest(String subject) {
    }

    public record TokenResponse(String accessToken, String tokenType, long expiresIn) {
    }

    private final JwtEncoder encoder;
    private final JwtProperties properties;

    public DevTokenController(SecretKey key, JwtProperties properties) {
        this.encoder = NimbusJwtEncoder.withSecretKey(key).algorithm(MacAlgorithm.HS256).build();
        this.properties = properties;
    }

    @PostMapping("/auth/token")
    public TokenResponse issue(@RequestBody TokenRequest request) {
        if (request.subject() == null || request.subject().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "subject обязателен");
        }
        Instant now = Instant.now();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer(properties.issuer())
                .subject(request.subject())
                .issuedAt(now)
                .expiresAt(now.plus(properties.ttl()))
                .build();
        JwsHeader header = JwsHeader.with(MacAlgorithm.HS256).build();
        String token = encoder.encode(JwtEncoderParameters.from(header, claims)).getTokenValue();
        return new TokenResponse(token, "Bearer", properties.ttl().toSeconds());
    }
}
