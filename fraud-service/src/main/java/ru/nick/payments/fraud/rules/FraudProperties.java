package ru.nick.payments.fraud.rules;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;
import java.time.Duration;

@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(BigDecimal newAccountMaxAmount, int maxOperationsPerWindow, Duration window) {
}
