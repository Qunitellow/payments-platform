package ru.nick.payments.payment.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.nick.payments.common.PaymentCompletedEvent;
import ru.nick.payments.common.PaymentCreatedEvent;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.common.Topics;
import ru.nick.payments.payment.domain.AccountRepository;
import ru.nick.payments.payment.domain.Payment;
import ru.nick.payments.payment.domain.PaymentRepository;
import ru.nick.payments.payment.outbox.OutboxService;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    public record Result(Payment payment, boolean created) {
    }

    private final PaymentRepository repository;
    private final AccountRepository accounts;
    private final OutboxService outbox;
    private final TransactionTemplate tx;

    public PaymentService(PaymentRepository repository, AccountRepository accounts, OutboxService outbox,
                          PlatformTransactionManager txManager) {
        this.repository = repository;
        this.accounts = accounts;
        this.outbox = outbox;
        this.tx = new TransactionTemplate(txManager);
    }

    /**
     * Создаёт платёж или возвращает ранее созданный по тому же Idempotency-Key.
     * Сначала проверяется, что счёт принадлежит пользователю: это авторизация (что можно делать),
     * а аутентификацию (кто это) уже выполнил шлюз по JWT.
     * Платёж и событие payments.created сохраняются в одной транзакции (outbox).
     * Гонку двух одинаковых запросов решает уникальный индекс в БД: проигравший
     * ловит нарушение ограничения и читает запись победителя в новой транзакции.
     */
    public Result create(String ownerId, String key, String accountId, BigDecimal amount, String currency) {
        if (!Boolean.TRUE.equals(tx.execute(s -> accounts.existsByIdAndOwnerId(accountId, ownerId)))) {
            throw new AccountAccessDeniedException(accountId);
        }
        BigDecimal normalized = amount.setScale(2, RoundingMode.UNNECESSARY);
        String fingerprint = fingerprint(accountId, normalized, currency);

        Optional<Payment> existing = tx.execute(s -> repository.findByIdempotencyKey(key));
        if (existing != null && existing.isPresent()) {
            return replay(existing.get(), fingerprint);
        }
        try {
            Payment saved = tx.execute(s -> {
                Payment payment = repository.saveAndFlush(
                        new Payment(key, fingerprint, ownerId, accountId, normalized, currency));
                outbox.enqueue(Topics.PAYMENTS_CREATED, payment.getAccountId(),
                        new PaymentCreatedEvent(UUID.randomUUID(), payment.getId(), payment.getAccountId(),
                                payment.getAmount(), payment.getCurrency(), payment.getCreatedAt()));
                return payment;
            });
            return new Result(saved, true);
        } catch (DataIntegrityViolationException race) {
            Payment winner = tx.execute(s -> repository.findByIdempotencyKey(key).orElseThrow(() -> race));
            return replay(winner, fingerprint);
        }
    }

    /**
     * Применяет решение антифрода. Идемпотентно: повторная доставка того же решения
     * (или второе, другое решение) не меняет уже завершённый платёж и не создаёт второе событие.
     */
    public void applyDecision(UUID paymentId, PaymentStatus decision, String reason) {
        if (decision == PaymentStatus.PENDING) {
            log.warn("Игнорируем решение PENDING для платежа {}", paymentId);
            return;
        }
        tx.executeWithoutResult(s -> {
            Payment payment = repository.findById(paymentId).orElse(null);
            if (payment == null) {
                log.warn("Решение для неизвестного платежа {}, пропускаем", paymentId);
                return;
            }
            if (payment.complete(decision)) {
                outbox.enqueue(Topics.PAYMENTS_COMPLETED, payment.getAccountId(),
                        new PaymentCompletedEvent(UUID.randomUUID(), payment.getId(), payment.getAccountId(),
                                decision, reason, Instant.now(), payment.getOwnerId()));
            }
        });
    }

    /** Платёж виден только владельцу. Чужой платёж неотличим от несуществующего. */
    public Optional<Payment> find(UUID id, String ownerId) {
        return repository.findById(id).filter(p -> ownerId.equals(p.getOwnerId()));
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
