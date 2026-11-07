package ru.nick.payments.payment.service;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.nick.payments.payment.domain.Payment;
import ru.nick.payments.payment.domain.PaymentRepository;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentService {

    public record Result(Payment payment, boolean created) {
    }

    private final PaymentRepository repository;
    private final TransactionTemplate tx;

    public PaymentService(PaymentRepository repository, PlatformTransactionManager txManager) {
        this.repository = repository;
        this.tx = new TransactionTemplate(txManager);
    }

    /**
     * Создаёт платёж или возвращает ранее созданный по тому же Idempotency-Key.
     * Гонку двух одинаковых запросов решает уникальный индекс в БД: проигравший
     * ловит нарушение ограничения и читает запись победителя в новой транзакции.
     */
    public Result create(String key, String accountId, BigDecimal amount, String currency) {
        BigDecimal normalized = amount.setScale(2, RoundingMode.UNNECESSARY);
        String fingerprint = fingerprint(accountId, normalized, currency);

        Optional<Payment> existing = tx.execute(s -> repository.findByIdempotencyKey(key));
        if (existing != null && existing.isPresent()) {
            return replay(existing.get(), fingerprint);
        }
        try {
            Payment saved = tx.execute(s ->
                    repository.saveAndFlush(new Payment(key, fingerprint, accountId, normalized, currency)));
            return new Result(saved, true);
        } catch (DataIntegrityViolationException race) {
            Payment winner = tx.execute(s -> repository.findByIdempotencyKey(key).orElseThrow(() -> race));
            return replay(winner, fingerprint);
        }
    }

    public Optional<Payment> find(UUID id) {
        return repository.findById(id);
    }

    private Result replay(Payment payment, String fingerprint) {
        if (!payment.getRequestFingerprint().equals(fingerprint)) {
            throw new IdempotencyConflictException(payment.getIdempotencyKey());
        }
        return new Result(payment, false);
    }

    private static String fingerprint(String accountId, BigDecimal amount, String currency) {
        try {
            String raw = accountId + "|" + amount.toPlainString() + "|" + currency;
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
