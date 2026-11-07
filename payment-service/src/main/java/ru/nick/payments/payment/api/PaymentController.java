package ru.nick.payments.payment.api;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ru.nick.payments.payment.service.PaymentService;

import java.util.UUID;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    private final PaymentService service;

    public PaymentController(PaymentService service) {
        this.service = service;
    }

    /**
     * 201 для нового платежа, 200 для повторного запроса с тем же Idempotency-Key,
     * 403 если счёт не принадлежит пользователю.
     */
    @PostMapping
    public ResponseEntity<PaymentResponse> create(@RequestHeader(UserHeader.NAME) String userId,
                                                  @RequestHeader("Idempotency-Key") String key,
                                                  @Valid @RequestBody CreatePaymentRequest request) {
        if (key.isBlank() || key.length() > 64) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Idempotency-Key должен быть непустым и не длиннее 64 символов");
        }
        PaymentService.Result result = service.create(userId, key, request.accountId(), request.amount(),
                request.currency());
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(PaymentResponse.from(result.payment()));
    }

    /** Чужой платёж отдаёт 404, а не 403: так нельзя узнать, существует ли платёж с таким id. */
    @GetMapping("/{id}")
    public PaymentResponse get(@RequestHeader(UserHeader.NAME) String userId, @PathVariable UUID id) {
        return service.find(id, userId)
                .map(PaymentResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Платёж не найден"));
    }
}
