package ru.nick.payments.fraud.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface FraudDecisionRepository extends JpaRepository<FraudDecision, UUID> {

    Optional<FraudDecision> findByPaymentId(UUID paymentId);

    boolean existsByAccountId(String accountId);

    long countByAccountIdAndCreatedAtAfter(String accountId, Instant since);
}
