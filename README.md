# outbox-dlq-lab

[English version](README.en.md)

Рабочий референс асинхронного обмена между сервисами **без
dual-write**: транзакционный outbox в PostgreSQL 16, relay с
`FOR UPDATE SKIP LOCKED` и publisher confirms, идемпотентный consumer,
retry-очереди с TTL и `x-death`, DLQ с redrive, HMAC-подпись HTTP-вызова и
Prometheus-метрики. Go 1.23, RabbitMQ 3.13, Docker Compose.

> Все пароли, ключи и секреты в репозитории — демонстрационные
> (`outbox`, `demo`, `demo-webhook-secret`). Не используйте их в production.

## Возможности

- Создание заказа (`orders`) и события `order.created` (`outbox`) в одной
  транзакции PostgreSQL.
- Relay: пачка кандидатов → короткая транзакция на строку с
  `FOR UPDATE SKIP LOCKED` → publish `persistent` + `mandatory` + confirm →
  `published_at`. Несколько relay не публикуют одно событие дважды.
- Ошибки публикации: `attempts += 1`, `last_error`, экспоненциальный backoff
  `base·2^(attempts−1)` с jitter `+0..20%`; после 5 попыток — `dead = true`.
- Недоступность RabbitMQ — инфраструктурный сбой: relay переподключается и не
  сжигает `attempts`/не помечает события dead.
- Consumer идемпотентен: `processed_events (event_id, consumer)` +
  `UPDATE orders SET status='confirmed'` + HTTP-вызов `mock-target` с
  HMAC-SHA256 в одной транзакции; повторная доставка даёт `ack` без эффекта.
- Retry через TTL-очереди `5s → 15s → 30s`, счётчик попыток из `x-death`;
  после 5 ошибок — сообщение в `events.dlq` и `dead = true` в outbox.
- Redrive через API сбрасывает `dead/attempts/last_error/published_at` —
  relay публикует событие заново.
- API с `X-Api-Key`, `/healthz`, `/readyz`, `/metrics`, встроенные миграции,
  graceful shutdown по SIGTERM/SIGINT, демо-инъекция сбоев.

## Архитектура

```mermaid
flowchart LR
  API[cmd/api: orders] -->|"BEGIN; INSERT orders; INSERT outbox; COMMIT"| PG[(PostgreSQL 16)]
  RELAY[cmd/relay] -->|"SELECT ... FOR UPDATE SKIP LOCKED"| PG
  RELAY -->|"publish mandatory + confirms"| MQ[(RabbitMQ: events)]
  MQ -->|"consume, prefetch"| CONS[cmd/consumer]
  CONS -->|"идемпотентно: processed_events + orders + webhook"| PG
  CONS -->|"nack -> events.retry (TTL 5s/15s/30s)"| MQ
  CONS -->|"после 5 ошибок"| DLQ[(RabbitMQ: events.dlq)]
  CONS -->|"HMAC-SHA256 POST /events"| T[cmd/mock-target]
  ADMIN[cmd/api: /v1/dlq, redrive] -->|"сброс dead/attempts в outbox"| PG
  RELAY -.->|"redrive: повторная публикация"| MQ
```

- `cmd/api` — REST API заказов, outbox/DLQ, redrive, health/ready/metrics.
- `cmd/relay` — публикация outbox в RabbitMQ, backoff и dead-пометка.
- `cmd/consumer` — обработка событий, retry/DLQ, admin-инъекция сбоев, метрики.
- `cmd/mock-target` — HTTP-приёмник с проверкой HMAC и счётчиком доставок.
- `cmd/migrate` — встроенные SQL-миграции с advisory lock.
- `internal/*` — домен, SQL/транзакции, брокер, relay, consumer, API,
  mock-target, метрики, конфиг, интеграционные тесты.

Схема данных: `orders`, `outbox`, `processed_events` (см.
`internal/migrate/migrations/0001_init.sql`). Частичный индекс
`outbox_pending_idx (next_attempt_at) WHERE published_at IS NULL AND dead = false`
обслуживает выборку relay.

## Быстрый старт

Требования: Docker Engine + Compose v2, `make`, `bash`, `curl`, `python3`;
для тестов без Docker-образа — Go 1.23.

```bash
docker compose up -d --build     # postgres, rabbitmq, migrate, api, relay, consumer, mock-target
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/outbox?limit=5

make demo                        # все демо-сценарии с нуля, пишет docs/demo.log
make test                        # postgres+rabbitmq, gofmt, go vet, go test -race ./...
make lint                        # только gofmt + go vet
make down                        # остановить
make clean                       # остановить и удалить volume'ы
```

Порты хоста по умолчанию: API `8080`, mock-target `9000`, consumer admin
`9092`, relay metrics `9091` (внутри compose), PostgreSQL `5432`, RabbitMQ
`5672`, RabbitMQ UI `15672` (`outbox` / `outbox`). Переопределение:
`API_PORT`, `MOCK_TARGET_PORT`, `CONSUMER_ADMIN_PORT`, `POSTGRES_PORT`,
`RABBITMQ_PORT`, `RABBITMQ_MANAGEMENT_PORT`.

Пример работы с API:

```bash
# создать заказ и событие order.created
curl -s -X POST http://localhost:8080/v1/orders \
  -H 'X-Api-Key: demo' -H 'Content-Type: application/json' \
  -d '{"customer_id":"alice","amount_minor":12500}'
# -> 201 {"order":{...,"status":"pending",...},"event_id":"..."}

curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/orders/<order_id>
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/outbox?limit=20
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/dlq?limit=20
curl -s -X POST -H 'X-Api-Key: demo' \
  http://localhost:8080/v1/dlq/<event_id>/redrive
```

## API

Все `/v1/*` требуют заголовок `X-Api-Key` (ключи — `API_KEYS`, демо `demo`);
`/healthz`, `/readyz`, `/metrics` открыты. Ошибки: `{"error":"..."}`.

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/v1/orders` | создать заказ и `order.created` в outbox одной транзакцией |
| GET | `/v1/orders/{id}` | статус заказа (`pending` → `confirmed`) |
| GET | `/v1/outbox?limit=50` | хвост outbox: `published_at`, `attempts`, `last_error`, `dead` |
| GET | `/v1/dlq?limit=50` | события с `dead = true` |
| POST | `/v1/dlq/{event_id}/redrive` | сбросить `dead/attempts/last_error/published_at` и вернуть в публикацию |
| GET | `/healthz`, `/readyz`, `/metrics` | liveness, readiness (ping PostgreSQL), Prometheus |

`POST /v1/orders` принимает `{"customer_id":"alice","amount_minor":12500}`
(`customer_id` непустой до 200 символов, `amount_minor > 0`) и возвращает
`201 {"order":{...},"event_id":"..."}`. Списки возвращают
`{"items":[...],"count":N}` (`limit` 1..500, по умолчанию 50). Redrive
возвращает `200 {"event":{...}}` или `404`, если dead-события нет.

## Как это работает

### Relay

1. Без блокировок выбирает пачку кандидатов:
   `WHERE published_at IS NULL AND dead = false AND next_attempt_at <= now()
   ORDER BY id LIMIT $1` (по умолчанию 100).
2. Для каждой строки открывает отдельную короткую транзакцию, перепроверяет
   строку через `SELECT ... FOR UPDATE SKIP LOCKED`, публикует конверт
   `{"event_id","event_type","aggregate_type","aggregate_id","occurred_at","payload"}`
   в topic-exchange `events` с routing key = `event_type`, `persistent`,
   `mandatory=true`, `message_id=event_id`, и ждёт publisher confirm.
3. Успех → `UPDATE outbox SET published_at = now(), last_error = NULL` + COMMIT.
4. Ошибка публикации (nack, mandatory return, channel-ошибка AMQP) →
   `attempts += 1`, `last_error`, `next_attempt_at = now() + backoff`; при
   `attempts >= 5` → `dead = true`. Событие видно в `GET /v1/dlq`.
5. Недоступность брокера (закрытое соединение, таймаут, сетевая ошибка,
   connection-level AMQP 320/541) → `ErrUnavailable`: транзакция строки
   откатывается без изменения `attempts`/`dead`, relay переподключается.

### Consumer

1. Разбор конверта; инъекция сбоя (`FAIL_FIRST_N` / `/admin/fail-next`) — до
   бизнес-транзакции.
2. Одна транзакция PostgreSQL:
   `INSERT INTO processed_events(event_id, consumer) ... ON CONFLICT DO NOTHING`;
   0 строк → дубликат, `ack` без вызова target; иначе
   `UPDATE orders SET status='confirmed'`, HTTP `POST` в `mock-target` с
   `X-Signature: sha256=<hmac>` и `COMMIT` только после успеха.
3. Любая ошибка откатывает и `processed_events` → сообщение уходит в retry.
4. Номер попытки = сумма `count` в `x-death` для `queue=events, reason=rejected`
   + 1. Пока попытка < 5: `nack(requeue=false)` → DLX `events.retry` →
   TTL-очередь `events.retry.1..3` (`5s, 15s, 30s`, последняя зациклена) →
   возврат в `events`; best-effort `attempts += 1` и `last_error` в outbox.
5. На 5-й ошибке копия сообщения публикуется в `events.dlq`, затем строка
   outbox помечается `dead=true`, `attempts += 1`, `last_error`, исходное
   сообщение `ack`. Ошибка публикации в DLQ → `nack(requeue=true)` без
   изменения outbox; ошибка `MarkDead` после DLQ → тоже requeue.
6. Redrive сбрасывает строку outbox, relay публикует событие заново; копия в
   `events.dlq` остаётся parking/audit-сообщением.

Heartbeat AMQP — 5s, `prefetch` — 10. TTL ретраев детерминированные, без
jitter; jitter `+0..20%` относится к backoff публикаций relay.

### Демо-инъекция сбоев

- Consumer (`CONSUMER_ADMIN_ADDR=:9092`): `POST /admin/fail-next {"count":N}`
  (`N<0` — падать всегда, `0` — выключить), `GET /admin/status`,
  `GET /healthz`, `GET /metrics`; env `FAIL_FIRST_N`.
- Mock-target (`:9000`): `POST /events` (проверка `X-Signature`),
  `GET /events`, `GET /events/{event_id}`, `POST /admin/fail-next`,
  `POST /admin/reset`, `GET /admin/status`, `GET /healthz`, `GET /metrics`.
- Relay (`:9091`): `GET /healthz`, `GET /readyz`, `GET /metrics`.

## Демо

`make demo` вызывает `scripts/demo.sh`: удаляет volume'ы, поднимает стек с
нуля (образ `outbox-dlq-lab:local` собирается, если его нет; `DEMO_REBUILD=1`
форсирует пересборку) и выполняет:

1. Happy path: заказ → outbox → relay → consumer → `confirmed`, доставка 1.
2. Два relay одновременно (`--scale relay=2`): 10 заказов, у всех
   `delivery_count == 1`.
3. Имитация падения между publish и `UPDATE published_at`: событие доставлено
   повторно, но `processed_events` и `mock-target` дают один эффект.
4. `docker compose stop rabbitmq`: 3 заказа созданы, outbox растёт,
   `attempts=0`, `dead=false`; после старта RabbitMQ всё доставлено.
5. `FAIL_FIRST_N=3`: 3 ошибки, TTL-интервалы `5s → 15s → 30s`, 4-я попытка
   успешна, заказ `confirmed`.
6. 5 ошибок → `dead=true` + `events.dlq` → `GET /v1/dlq` → redrive → успех.
7. Снимок метрик `/metrics`.

Полный вывод последнего прогона — [`docs/demo.log`](docs/demo.log) (в нём
порты `18081/19001/19093`: на машине, где снимался лог, 8080 и 9000 были
заняты; по умолчанию используются 8080/9000/9092).

## Тесты и CI

```bash
make test    # останавливает app-контейнеры, поднимает postgres+rabbitmq, gofmt/vet + go test -race ./...
make lint    # gofmt + go vet без Docker
```

Интеграционные тесты (`internal/integration`) работают на **реальных
PostgreSQL 16 и RabbitMQ 3.13** (`TEST_DATABASE_URL`, `TEST_RABBITMQ_URL`):
уникальный prefix очередей на тест, сокращённые TTL, недоступность брокера
эмулируется TCP-прокси перед настоящим RabbitMQ. Покрыты: атомарность
заказа+outbox и rollback, конкурентные relay (`delivery_count=1`), падение
между publish и отметкой, outage брокера, `FAIL_FIRST_N=3` с ростом
интервалов, 5 ошибок → DLQ → redrive, backoff/jitter relay, ошибки
DLQ-публикации и `MarkDead`, идемпотентность миграций; плюс unit-тесты домена,
брокера и mock-target.

CI (`.github/workflows/ci.yml`): `gofmt`, `go vet`, `staticcheck` (v0.5.1),
`go test -race ./...`, `go build ./...`, сборка Docker-образа, проверка
`uid=10001`, `docker compose config`, `gitleaks`.

## Trade-offs и ограничения

**Почему outbox, а не `INSERT` + publish.** При dual-write процесс может
упасть между коммитом заказа и публикацией (заказ есть, события нет навсегда)
или между публикацией и коммитом (событие о несуществующем заказе); при
недоступном RabbitMQ запрос либо падает, либо теряет событие. Outbox пишет
бизнес-данные и намерение опубликовать событие в одной транзакции, а relay
доставляет их at-least-once.

**Outbox vs CDC / Debezium.** Outbox — явная таблица и формат события в коде,
минимум инфраструктуры, но polling и нагрузка на БД (индекс, `UPDATE`,
autovacuum). CDC читает WAL потоково с меньшей задержкой, но добавляет
Kafka Connect/слоты репликации, делает схему БД контрактом и усложняет
трансформации и эксплуатацию.

**Порядок по `aggregate_id`.** В демо одна очередь `events` и один consumer —
порядок публикации сохраняется. Несколько consumer'ов, TTL-retry и redrive
могут менять порядок. Для строгого порядка по агрегату нужны routing key =
`aggregate_id` (или партиционированные очереди), один consumer на партицию
(`x-single-active-consumer`) и per-aggregate ретраи/блокировки.

**At-least-once vs exactly-once.** Relay даёт at-least-once: падение между
publish и коммитом `published_at` приводит к повторной публикации. Consumer
обеспечивает идемпотентность эффекта в PostgreSQL через `processed_events` с
ключом `(event_id, consumer)`; смена `CONSUMER_NAME` приведёт к повторной
обработке. Внешний HTTP-вызов совершается до `COMMIT`, поэтому при падении
после успеха target до коммита вызов повторится — `mock-target` считает
доставки по `event_id` и не подавляет дубли, показывая at-least-once;
production-получатель должен быть идемпотентен сам. Exactly-once end-to-end
без идемпотентного получателя недостижим.

**10 000 событий/с.** Текущая реализация — референс с последовательным
publish+confirm на сообщение. Нужны: батчевые confirm'ы, несколько relay и
пачки 500–1000, партиционирование outbox и retention опубликованных строк,
отдельная БД/схема, quorum queues и несколько каналов, пул воркеров/батчевые
ack у consumer, retention `processed_events`, идемпотентные внешние вызовы,
метрики лага/глубин очередей/retry/DLQ, при необходимости — переход на CDC.

**Ограничения референса:** один тип события и одна очередь; outbox не
чистится; redrive не удаляет parking-копию из `events.dlq`; mock-target
хранит состояние в памяти; graceful shutdown реализован, но не покрыт
отдельным автотестом; API-ключ статический без RBAC/rate-limit; нет TLS;
порядок гарантируется только для одного consumer'а и одной очереди.

## Конфигурация

Полный список — в [`.env.example`](.env.example).

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `DATABASE_URL` | `postgres://outbox:outbox@localhost:5432/outbox_lab?sslmode=disable` | PostgreSQL |
| `RABBITMQ_URL` / `RABBITMQ_TOPOLOGY_PREFIX` | `amqp://outbox:outbox@localhost:5672/` / пусто | RabbitMQ и prefix имён (тесты) |
| `API_ADDR` / `API_KEYS` | `:8080` / `demo` | адрес API и ключи через запятую |
| `RELAY_METRICS_ADDR` / `RELAY_RECONNECT_INTERVAL` | `:9091` / `1s` | health/metrics relay и пауза переподключения |
| `OUTBOX_BATCH_SIZE` / `OUTBOX_POLL_INTERVAL` | `100` / `500ms` | размер пачки и пауза polling |
| `OUTBOX_MAX_ATTEMPTS` / `OUTBOX_BACKOFF_BASE` / `OUTBOX_PUBLISH_TIMEOUT` | `5` / `1s` / `5s` | попытки до `dead`, база backoff, таймаут confirm |
| `CONSUMER_NAME` | `orders-consumer` | имя consumer в `processed_events` |
| `CONSUMER_ADMIN_ADDR` / `CONSUMER_PREFETCH` | `:9092` / `10` | admin/health/metrics и QoS prefetch |
| `CONSUMER_MAX_ATTEMPTS` / `RETRY_TTLS` | `5` / `5s,15s,30s` | попыток до DLQ и TTL retry-очередей |
| `FAIL_FIRST_N` | `0` | первые N доставок consumer'а падают |
| `MOCK_TARGET_ADDR` / `MOCK_TARGET_URL` | `:9000` / `http://localhost:9000/events` | адрес и URL приёмника |
| `MOCK_TARGET_TIMEOUT` / `WEBHOOK_SECRET` | `5s` / `demo-webhook-secret` | таймаут вызова и секрет HMAC-SHA256 |
| `LOG_LEVEL` / `SHUTDOWN_TIMEOUT` | `info` / `10s` | логи и graceful shutdown |

## Структура проекта

```text
cmd/            api, relay, consumer, mock-target, migrate
internal/       broker, config, consumer, domain, httpapi, integration,
                logging, metrics, migrate, mocktarget, relay, store
scripts/        demo.sh, test.sh
docs/demo.log   вывод последнего успешного демо
```

## Лицензия

[MIT](LICENSE).
