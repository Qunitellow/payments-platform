package ru.nick.payments.notification.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.nick.payments.common.PaymentCompletedEvent;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.notification.domain.Notification;
import ru.nick.payments.notification.domain.NotificationRepository;

import java.util.Optional;
import java.util.UUID;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository repository;
    private final NotificationSender sender;
    private final TransactionTemplate tx;

    public NotificationService(NotificationRepository repository, NotificationSender sender,
                               PlatformTransactionManager txManager) {
        this.repository = repository;
        this.sender = sender;
        this.tx = new TransactionTemplate(txManager);
    }

    /**
     * Отправляет уведомление об итоге платежа и пишет его в журнал. Идемпотентно: если по платежу
     * уведомление уже есть, повторная доставка события ничего не делает. Гонку двух доставок
     * решает уникальный payment_id: проигравшая транзакция откатится, повтор увидит запись и выйдет.
     * <p>
     * Если отправка прошла, а фиксация транзакции упала, после повтора уведомление уйдёт ещё раз.
     * Для внешнего канала это неустранимо (at-least-once): дубль отсекает получатель или канал по ключу.
     */
    public void handle(PaymentCompletedEvent event) {
        tx.executeWithoutResult(status -> {
            if (repository.existsByPaymentId(event.paymentId())) {
                log.info("Уведомление по платежу {} уже отправлено, повтор пропускаем", event.paymentId());
                return;
            }
            String message = text(event);
            sender.send(event.accountId(), message);
            repository.saveAndFlush(new Notification(event.paymentId(), event.ownerId(), event.accountId(),
                    event.status(), message));
        });
    }

    /** Уведомление видно только владельцу счёта. Чужое неотличимо от несуществующего. */
    public Optional<Notification> findByPayment(UUID paymentId, String ownerId) {
        return repository.findByPaymentId(paymentId).filter(n -> ownerId.equals(n.getOwnerId()));
    }

    private static String text(PaymentCompletedEvent event) {
        if (event.status() == PaymentStatus.APPROVED) {
            return "Платёж " + event.paymentId() + " одобрен";
        }
        return "Платёж " + event.paymentId() + " отклонён: " + event.reason();
    }
}
