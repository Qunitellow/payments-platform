package ru.nick.payments.notification.api;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.notification.domain.Notification;
import ru.nick.payments.notification.service.NotificationService;

import java.time.Instant;
import java.util.UUID;

/** Журнал отправок: посмотреть, ушло ли уведомление по платежу. */
@RestController
@RequestMapping("/notifications")
public class NotificationController {

    public record NotificationResponse(UUID id, UUID paymentId, String accountId, PaymentStatus status,
                                       String message, Instant createdAt) {
        static NotificationResponse of(Notification n) {
            return new NotificationResponse(n.getId(), n.getPaymentId(), n.getAccountId(), n.getStatus(),
                    n.getMessage(), n.getCreatedAt());
        }
    }

    private final NotificationService service;

    public NotificationController(NotificationService service) {
        this.service = service;
    }

    @GetMapping("/{paymentId}")
    public ResponseEntity<NotificationResponse> byPayment(@PathVariable UUID paymentId) {
        return ResponseEntity.of(service.findByPayment(paymentId).map(NotificationResponse::of));
    }
}
