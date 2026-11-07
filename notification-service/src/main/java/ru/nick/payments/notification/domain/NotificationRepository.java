package ru.nick.payments.notification.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface NotificationRepository extends JpaRepository<Notification, UUID> {

    Optional<Notification> findByPaymentId(UUID paymentId);

    boolean existsByPaymentId(UUID paymentId);
}
