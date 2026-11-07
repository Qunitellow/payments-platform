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
- Этап 1 (payment-service: REST, Liquibase, идемпотентность по `Idempotency-Key`): готов, проверен, закоммичен.
- Этап 2 (outbox, Kafka, fraud-service): готов. `mvn -B verify` зелёный (21 тест), поток проверен вручную на compose: одобрение, отказ по `NEW_ACCOUNT_LIMIT` и `VELOCITY`.
- Этап 3 (notification-service, повторы, DLT): готов. `mvn -B verify` зелёный (27 тестов), поток до уведомления и попадание битого сообщения в DLT проверены вручную на compose.
- Следующий: этап 4 (шлюз, JWT, лимиты в Redis, метрики, Prometheus, Grafana), затем этап 5.
- Топики создают сами сервисы через `NewTopic` (`Topics.PARTITIONS`), автосоздание на брокере выключено (и во встроенном Kafka в тестах). Новый сервис, который читает или пишет топик, тоже должен его объявить, а потребитель ещё и `<топик>.DLT`.
- Повторы и DLT: `messaging/KafkaErrorHandlingConfig` в каждом сервисе, настройки `app.kafka.retry`.
- `payment-service` из IntelliJ на :8081 у владельца может работать на старой сборке; для ручной проверки свежий jar запускали на :8091.

## Правила
- Один этап за раз, после каждого зелёного этапа предлагать коммит.
- Не усложнять: проект учебный, но решения должны быть объяснимы на собеседовании. Компромиссы записывать в раздел «Решения и компромиссы» в README.
- Правила антифрода учебные, не привязывать к реальным системам работодателя.
- `.github/workflows/ci.yml` уже в репозитории; менять только по необходимости.
