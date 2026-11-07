package ru.nick.payments.payment.service;

/**
 * Счёт не принадлежит пользователю или не существует. Оба случая дают один ответ (403),
 * чтобы по ошибке нельзя было узнать, существует ли чужой счёт.
 */
public class AccountAccessDeniedException extends RuntimeException {

    public AccountAccessDeniedException(String accountId) {
        super("Нет доступа к счёту " + accountId);
    }
}
