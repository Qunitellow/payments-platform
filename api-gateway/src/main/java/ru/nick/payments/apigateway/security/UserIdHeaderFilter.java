package ru.nick.payments.apigateway.security;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.security.Principal;

/**
 * Передаёт сервисам пользователя из проверенного JWT (claim sub) в заголовке X-User-Id.
 * Заголовок, присланный клиентом, всегда затирается: иначе любой мог бы назваться другим пользователем.
 * Шлюз отвечает за аутентификацию (кто это), сервисы по этому заголовку решают авторизацию
 * (что ему можно: платить с какого счёта, какой платёж смотреть).
 */
@Component
public class UserIdHeaderFilter implements GlobalFilter, Ordered {

    public static final String HEADER = "X-User-Id";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        return exchange.getPrincipal()
                .map(Principal::getName)
                .defaultIfEmpty("")
                .flatMap(user -> chain.filter(exchange.mutate()
                        .request(request -> request.headers(headers -> {
                            headers.remove(HEADER);
                            if (!user.isEmpty()) {
                                headers.set(HEADER, user);
                            }
                        }))
                        .build()));
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }
}
