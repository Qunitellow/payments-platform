package ru.nick.payments.notification.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Имитация канала доставки (SMS, push, email). В реальной системе здесь был бы вызов внешнего API,
 * который может временно отказать. Отдельный бин, чтобы в тестах подменять его и проверять повторы.
 */
@Component
public class NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);

    public void send(String accountId, String message) {
        log.info("Уведомление для счёта {}: {}", accountId, message);
    }
}
