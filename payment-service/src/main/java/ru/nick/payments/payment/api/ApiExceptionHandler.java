package ru.nick.payments.payment.api;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ru.nick.payments.payment.service.AccountAccessDeniedException;
import ru.nick.payments.payment.service.IdempotencyConflictException;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(IdempotencyConflictException.class)
    public ProblemDetail conflict(IdempotencyConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(AccountAccessDeniedException.class)
    public ProblemDetail forbidden(AccountAccessDeniedException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, e.getMessage());
    }

    /** Нет пользователя значит запрос пришёл не через шлюз: 401. Остальные обязательные заголовки дают 400. */
    @ExceptionHandler(MissingRequestHeaderException.class)
    public ProblemDetail missingHeader(MissingRequestHeaderException e) {
        HttpStatus status = UserHeader.NAME.equalsIgnoreCase(e.getHeaderName())
                ? HttpStatus.UNAUTHORIZED : HttpStatus.BAD_REQUEST;
        return ProblemDetail.forStatusAndDetail(status, "Нет заголовка " + e.getHeaderName());
    }
}
