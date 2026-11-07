# payments-platform

Учебная платёжная платформа с антифродом: api-gateway, payment-service, fraud-service, notification-service.
Архитектура и план этапов — в отдельном документе (см. раздел «Этапы»).

## Статус

Этап 1: payment-service — REST `POST /payments` с `Idempotency-Key`, Liquibase, PostgreSQL, интеграционные тесты на Testcontainers (нужен запущенный Docker).

## Запуск инфраструктуры

```
docker compose -f deploy/compose/docker-compose.yml up -d
```

Поднимает PostgreSQL 17 (базы payment, fraud, notification), Kafka в режиме KRaft и Redis.

## Сборка

```
mvn -B verify
```

Нужны Java 21 и Maven 3.9+.

## Порты сервисов

| Сервис | Порт |
| --- | --- |
| api-gateway | 8080 |
| payment-service | 8081 |
| fraud-service | 8082 |
| notification-service | 8083 |

## Решения и компромиссы

Раздел заполняется по ходу работы: что выбрано, почему, что упрощено относительно продакшена.
