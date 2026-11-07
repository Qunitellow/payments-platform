package ru.nick.payments.payment.api;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import ru.nick.payments.payment.domain.Account;
import ru.nick.payments.payment.domain.AccountRepository;

import java.time.Instant;
import java.util.List;

/** Счета текущего пользователя: открыть новый и посмотреть свои. */
@RestController
@RequestMapping("/accounts")
public class AccountController {

    public record AccountResponse(String id, Instant createdAt) {
        static AccountResponse of(Account a) {
            return new AccountResponse(a.getId(), a.getCreatedAt());
        }
    }

    private final AccountRepository accounts;

    public AccountController(AccountRepository accounts) {
        this.accounts = accounts;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AccountResponse open(@RequestHeader(UserHeader.NAME) String userId) {
        return AccountResponse.of(accounts.save(Account.openFor(userId)));
    }

    @GetMapping
    public List<AccountResponse> mine(@RequestHeader(UserHeader.NAME) String userId) {
        return accounts.findByOwnerIdOrderByCreatedAt(userId).stream().map(AccountResponse::of).toList();
    }
}
