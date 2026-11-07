package ru.nick.payments.notification.api;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.nick.payments.common.PaymentStatus;
import ru.nick.payments.notification.domain.Notification;
import ru.nick.payments.notification.service.NotificationService;

import java.time.Instant;
import java.util.UUID;

/**
 * Журнал отправок: посмотреть, ушло ли уведомление по платежу. Пользователя передаёт шлюз
 * в заголовке X-User-Id (claim sub из JWT); без него запрос пришёл не через шлюз.
 */
@RestController
@RequestMapping("/notifications")
public class NotificationController {

    static final String USER_HEADER = "X-User-Id";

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

    /** Чужое уведомление отдаёт 404, а не 403: так нельзя узнать, существует ли платёж. */
    @GetMapping("/{paymentId}")
    public ResponseEntity<NotificationResponse> byPayment(@RequestHeader(USER_HEADER) String userId,
                                                          @PathVariable UUID paymentId) {
        return ResponseEntity.of(service.findByPayment(paymentId, userId).map(NotificationResponse::of));
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    ProblemDetail missingUser(MissingRequestHeaderException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, "Нет заголовка " + e.getHeaderName());
    }
}
