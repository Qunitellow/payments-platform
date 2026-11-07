package ru.nick.payments.apigateway.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Параметры JWT. Токены подписаны HS256 общим секретом: для учебного проекта без отдельного
 * сервера авторизации это самый простой вариант. В продакшене токены выдаёт IdP (например, Keycloak),
 * а шлюз проверяет подпись по его открытому ключу (jwk-set-uri) и секрета не знает.
 *
 * @param secret секрет подписи, не короче 32 байт (требование HS256)
 * @param issuer ожидаемый издатель (claim iss)
 * @param ttl    срок жизни токенов, которые выдаёт dev-эндпоинт
 */
@ConfigurationProperties("app.jwt")
public record JwtProperties(String secret, String issuer, Duration ttl) {
}
