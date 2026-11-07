# payments-platform

Учебная платёжная платформа с антифродом. Цель: портфолио-проект для собеседований на Java-разработчика (Middle+/Senior, Москва). Общаться с владельцем проекта по-русски. Полная архитектура: `docs/architecture.md`.

## Стек
Java 21 (Temurin), Spring Boot 4.0.1, Maven (есть `mvnw`), PostgreSQL 17, Liquibase, Kafka 4.x (KRaft, образ apache/kafka), Redis, Testcontainers, JUnit 5, AssertJ, Awaitility. Окружение: Windows 10, PowerShell, Docker Desktop (WSL2).

## Модули
common (имена топиков, статусы), api-gateway :8080, payment-service :8081, fraud-service :8082, notification-service :8083.

## Команды
- Инфраструктура: `docker compose -f deploy/compose/docker-compose.yml up -d`
- Сборка и тесты: `mvn -B verify` (интеграционные тесты используют Testcontainers, Docker должен быть запущен)

## Состояние
- Этап 0 (каркас): готов, сборка зелёная.
- Этап 1 (payment-service: REST, Liquibase, идемпотентность по `Idempotency-Key`, тесты): код написан, но не проверен. Первым делом запустить `mvn -B verify` и исправить ошибки. Зависимости Spring Boot 4 и Testcontainers 2 (`testcontainers-junit-jupiter`, `testcontainers-postgresql`) подобраны без проверки.
- Старый файл-заглушка `payment-service/src/test/java/ru/nick/payments/payment/PaymentServiceApplicationTests.java` нужно удалить, если он ещё есть.
- Дальше по плану: этап 2 (outbox + Kafka, fraud-service), этапы 3–5.

## Правила
- Один этап за раз, после каждого зелёного этапа предлагать коммит.
- Не усложнять: проект учебный, но решения должны быть объяснимы на собеседовании. Компромиссы записывать в раздел «Решения и компромиссы» в README.
- Правила антифрода учебные, не привязывать к реальным системам работодателя.
- `.github/workflows/ci.yml` уже в репозитории; менять только по необходимости.
