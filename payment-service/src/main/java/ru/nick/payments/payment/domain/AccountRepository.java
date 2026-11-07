package ru.nick.payments.payment.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface AccountRepository extends JpaRepository<Account, String> {

    boolean existsByIdAndOwnerId(String id, String ownerId);

    List<Account> findByOwnerIdOrderByCreatedAt(String ownerId);
}
