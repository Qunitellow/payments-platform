package ru.nick.payments.apigateway.routing;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.ratelimit.PrincipalNameKeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Маршруты к сервисам. Лимит запросов считается в Redis на пользователя (claim sub из JWT):
 * алгоритм token bucket, пополнение replenish-rate токенов в секунду, запас burst-capacity.
 * Счётчики в Redis общие, поэтому лимит работает и при нескольких экземплярах шлюза.
 * Если Redis недоступен, RedisRateLimiter пропускает запросы (fail open): шлюз не падает вместе с Redis.
 */
@Configuration
public class RoutesConfig {

    @Bean
    RedisRateLimiter redisRateLimiter(@Value("${app.rate-limit.replenish-rate}") int replenishRate,
                                      @Value("${app.rate-limit.burst-capacity}") long burstCapacity) {
        return new RedisRateLimiter(replenishRate, burstCapacity, 1);
    }

    @Bean
    RouteLocator routes(RouteLocatorBuilder builder, RedisRateLimiter limiter,
                        @Value("${app.routes.payment-uri}") String paymentUri,
                        @Value("${app.routes.notification-uri}") String notificationUri) {
        PrincipalNameKeyResolver byUser = new PrincipalNameKeyResolver();
        return builder.routes()
                .route("payment-service", r -> r.path("/payments/**", "/accounts/**")
                        .filters(f -> f.requestRateLimiter(c -> c.setRateLimiter(limiter).setKeyResolver(byUser)))
                        .uri(paymentUri))
                .route("notification-service", r -> r.path("/notifications/**")
                        .filters(f -> f.requestRateLimiter(c -> c.setRateLimiter(limiter).setKeyResolver(byUser)))
                        .uri(notificationUri))
                .build();
    }
}
