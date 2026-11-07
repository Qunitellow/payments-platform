# payments-platform

Учебная платёжная платформа с антифродом. Цель: портфолио-проект для собеседований на Java-разработчика (Middle+/Senior, Москва). Общаться с владельцем проекта по-русски. Полная архитектура: `docs/architecture.md`.

## Стек
Java 21 (Temurin), Spring Boot 4.0.1, Spring Cloud 2025.1.4 (Gateway, WebFlux), Maven (есть `mvnw`), PostgreSQL 17, Liquibase, Kafka 4.x (KRaft, образ apache/kafka), Redis, Micrometer + Prometheus/Grafana, OpenTelemetry + Jaeger, Testcontainers, JUnit 5, AssertJ, Awaitility, k6, kind. Окружение: Windows 10, PowerShell, Docker Desktop (WSL2).

## Модули
common (имена топиков, статусы), api-gateway :8080, payment-service :8081, fraud-service :8082, notification-service :8083, e2e-tests (сквозные тесты: все сервисы в контейнерах из deploy/docker/Dockerfile, клиент только через шлюз).

## Команды
- Инфраструктура: `docker compose -f deploy/compose/docker-compose.yml up -d`
- Сборка и тесты: `mvn -B verify` (интеграционные и сквозные тесты используют Testcontainers, Docker должен быть запущен; около 2 минут)
- Стенд в Kubernetes: `pwsh deploy/kind/up.ps1` (шлюз :18080), удаление `pwsh deploy/kind/down.ps1`; нагрузка `k6 run deploy/load/payments.js`

## Состояние
- Этап 0 (каркас): готов, сборка зелёная.
- Этап 1 (payment-service: REST, Liquibase, идемпотентность по `Idempotency-Key`): готов, проверен, закоммичен.
- Этап 2 (outbox, Kafka, fraud-service): готов. `mvn -B verify` зелёный (21 тест), поток проверен вручную на compose: одобрение, отказ по `NEW_ACCOUNT_LIMIT` и `VELOCITY`.
- Этап 3 (notification-service, повторы, DLT): готов. `mvn -B verify` зелёный (27 тестов), поток до уведомления и попадание битого сообщения в DLT проверены вручную на compose.
- Этап 4 (шлюз, JWT, лимиты в Redis, метрики, Prometheus, Grafana): готов. `mvn -B verify` зелёный (32 теста); вручную проверены поток через шлюз, 401 и 429, дашборд Grafana и срабатывание алерта на DLT.
- Этап 5 (kind, k6, JFR, README и схема): готов. Стенд `pwsh deploy/kind/up.ps1` (шлюз :18080), нагрузка `deploy/load/payments.js`, результаты и найденные узкие места в README («Нагрузка»). По итогам нагрузки: пакетная отправка outbox и `spring.kafka.listener.concurrency: 3`.
- Все этапы плана (0–5) выполнены. Дальнейшие улучшения только по запросу владельца.
- Доработки после плана (все закоммичены, CI зелёный): outbox (пробуждение после коммита, очистка, частичные индексы, 2 реплики payment-service в kind), авторизация (счета и владельцы, `X-User-Id` от шлюза, 403/404), трейсинг (OpenTelemetry → Jaeger в compose, traceparent через outbox), сквозные тесты `e2e-tests`. `mvn -B verify`: 51 тест.
- Трейсинг в Boot 4: выключенный экспорт (`management.tracing.export.enabled=false`) выключает и пропагацию. Отключать только `management.tracing.export.otlp.enabled`, в тестах `@AutoConfigureTracing`.
- Владелец просил коммитить и пушить каждую доработку сам после зелёной сборки (решение от 2026-11-07).
- На машине владельца задан HTTP(S)_PROXY на 127.0.0.1:10809; `up.ps1` не передаёт этот прокси в kind и грузит образы с хоста.
- Шлюз: Spring Cloud 2025.1.4 (Gateway 5.0, WebFlux). JWT HS256, dev-токены `POST /auth/token` только с профилем `local`. Маршруты и лимиты в `api-gateway/.../routing/RoutesConfig`.
- Мониторинг в compose: Prometheus :9090 (`deploy/compose/prometheus`, сервисы скрейпятся с `host.docker.internal`), Grafana :3000 (дашборд в `deploy/compose/grafana/dashboards`).
- На Windows `mvn verify` падает на repackage, если jar сервиса запущен: перед сборкой останавливать запущенные jar.
- Топики создают сами сервисы через `NewTopic` (`Topics.PARTITIONS`), автосоздание на брокере выключено (и во встроенном Kafka в тестах). Новый сервис, который читает или пишет топик, тоже должен его объявить, а потребитель ещё и `<топик>.DLT`.
- Повторы и DLT: `messaging/KafkaErrorHandlingConfig` в каждом сервисе, настройки `app.kafka.retry`.

## Правила
- Один этап за раз, после каждого зелёного этапа предлагать коммит.
- Не усложнять: проект учебный, но решения должны быть объяснимы на собеседовании. Компромиссы записывать в раздел «Решения и компромиссы» в README.
- Правила антифрода учебные, не привязывать к реальным системам работодателя.
- `.github/workflows/ci.yml` уже в репозитории; менять только по необходимости.
