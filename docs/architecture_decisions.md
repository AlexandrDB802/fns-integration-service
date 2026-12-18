# ADR: Микросервис интеграции с ФНС (эмулятор)

Статус: принято, реализовано
Обновлено: 18.12.2026

## Контекст

Тестовое задание: адаптер между внутренним REST API и SOAP-сервисом ФНС (эмулятором).
Привязка самозанятого (НП НПД) к Партнёру, асинхронный поллинг статусов, полный аудит
SOAP-трафика в БД, строгие rate-лимиты с обязательной очередью.

## Поток данных

```
Клиент --> REST API (POST /api/users/bind, GET /api/users/{inn}, GET /api/users/by-id/{user_id})
REST API --> БД: users (статусы) и integration_audit_log (raw XML запросов И ответов)
REST API --> очередь (put_nowait) --> воркеры --> SOAP эмулятор ФНС
Сканнер по БД (тик 2 c) --> очередь --> воркеры --> SOAP --> БД (аудит + статусы)
```

## Решения

### D1. Фреймворк

РЕШЕНО: **FastAPI**. Асинхронный обработчик ставит задачу в очередь без ожидания
SOAP. Синхронный `schedule_user` вызывается в том же event loop, что и воркеры:
`asyncio.Queue` не предназначена для доступа из пула потоков.

### D2. Фоновый поллинг

Варианты: A) долгоживущая задача на каждый bind; B) stateless-сканнер; C) Celery + Redis.
РЕШЕНО: **B** — состояние в БД (`status` + `next_poll_at`), тик сканера --> очередь -->
воркеры. Первый шаг ставится в очередь сразу после записи в БД, без ожидания тика.
После рестарта сканер подбирает оставшиеся активные записи.

### D2a. Celery vs asyncio

РЕШЕНО: **asyncio-очередь внутри одного процесса, без брокера**. Воркеры из
`QUEUE_WORKERS` используют общий лимитер и множество занятых ключей. Для запуска
нескольких процессов или реплик нужны общая координация лимита и захват задач в БД.

### D3. Очередь и лимиты

- бакет 1: **1 запрос / 5 сек** суммарно на `GetMessageRequest` + `GetBindPartnerStatusRequest`
  — `SharedPollRateLimiter` держит блокировку на время шага, отсчитывая интервал
  от его завершения, а при старте — от создания лимитера. Это консервативнее
  отсчёта до записи аудита и исключает сближение отправок при медленной записи
- бакет 2: **5 запросов / час** на одну активную заявку — интервал 12 минут
  (`APP_STATUS_INTERVAL_SECONDS=720`). Перед отправкой проверяем срок и резервируем
  `next_status_at` и `next_poll_at` одним `UPDATE ... WHERE ... RETURNING`.
  Ошибка отправки нового запроса статуса: повтор через `max(интервал, backoff)`.
  При получении второго `MessageId` отсчитываем интервал для следующего запроса
  статуса от подтверждения отправки. Чтение сообщения не сдвигает этот срок.
- превышение лимита: ожидание в очереди, **без отклонения запросов** (требование ТЗ)
- HTTP 429: `Retry-After` сохраняется в `integration_audit_log.retry_at`; пока срок
  не истёк, все SOAP-отправки стенда приостановлены, REST продолжает принимать запросы.
  `rate_limit_hits` отделён от обычного `attempts`; после `MAX_RATE_LIMIT_HITS`
  заявка становится `FAILED`.
- дедупликация: частичный уникальный индекс `users(phone)` для `PENDING/IN_PROGRESS`
  плюс `QueueManager`, ключ `user:<id>`. Одинаковый повтор POST идемпотентно получает
  существующую заявку; конфликтующие данные возвращают `409`.
- трактовка «1 уникальный запрос в 5 сек»: общий бюджет на оба поллинг-метода
- из общего лимита исключена только первичная привязка; `SendMessageRequest` с
  `GetBindPartnerStatusRequest` расходует оба лимита, чтение любого сообщения — общий

Ключ очереди защищает от одновременного исполнения одной записи. Одинаковый повтор
POST получает существующую активную запись, конфликтующие данные возвращают `409`.
Если ответ на уже принятый `SendMessageRequest` потерян,
повторная отправка возможна: в протоколе нет ключа идемпотентности для этого шага.

### D4. БД и доступ к данным

РЕШЕНО: **чистый SQL, без ORM** (требование вакансии).
asyncpg (PostgreSQL) / aiosqlite (SQLite); адаптер плейсхолдеров `?` --> `$n`.
Миграции: SQL-скрипты в `migrations/` + раннер `schema_migrations`.
Каждая миграция и запись её версии выполняются в одной транзакции. Миграция
`002_async_status` переносит прежний срок проверки для активных заявок с `application_id`.
`003_bind_limits` добавляет `requested_inn`, отдельный счётчик 429, срок глобальной
паузы, нормализует телефоны и атомарно закрывает уже существующие активные дубли,
сохраняя их аудит.
`next_poll_at` управляет следующим шагом, `next_status_at` — только возможностью
отправить новый бизнес-запрос статуса. Пока есть `status_message_id`, новый запрос
статуса запрещён, даже когда `next_status_at` уже прошёл.
Права пользователя: JSON-массив в колонке `permissions` (ТЗ допускает JSON/массив/m2m).

SQLite 3.35+ использует autocommit. `execute_fetchall` выполняет оператор и забирает
результат `RETURNING` за один вызов рабочего потока aiosqlite. Отдельный `commit()`
общего соединения мог прерывать конкурирующие операции с ещё открытым курсором.

### D5. SOAP-клиент

httpx + ручные XML-шаблоны (`app/soap/envelopes.py`) + stdlib ElementTree; **без zeep**.
Транспорт: `keepalive_expiry=1 c` — uvicorn-серверы закрывают idle keep-alive соединение
через ~5 с, что совпадает с интервалом поллинга; без ограничения возникала гонка
(`ReadError` при переиспользовании закрытого сокета) — поймано на docker-smoke, исправлено.
Имена элементов подтверждены по XSD `scheme-v0_35_190126.xsd`:

- `PostBindPartnerWithPhoneRequest`: `Phone`, `Permissions` (1..unbounded)
- `PostBindPartnerWithPhoneResponse`: `Id`
- `GetBindPartnerStatusRequest`: `Id`
- `GetBindPartnerStatusResponse`: `Result`, `Inn`, `Permissions`, `ProcessingTime`

XSD задаёт бизнес-данные, а не транспорт. На стенде прямой `GetBindPartnerStatusRequest`
в SOAP Body вернул Fault «Неизвестная транспортная операция». Обёртка
`SendMessageRequest/Message` принята и дала второй `MessageId`. Ответ бизнес-операции
читается в `GetMessageResponse/Message`. В аудите отправка проверки отмечается как
`GetBindPartnerStatusRequest` (запрос связан с `application_id`, ответ с новым
`MessageId`), чтение — `GetMessageRequest` с соответствующим `MessageId`.

`inspect_response` проверяет транспорт и ожидаемый вид бизнес-ответа для этапа.
У `GetMessageResult` отдельно представлены `processing_status`, `application_id`,
`bind_status` и `platform_error`. В `soap_status` пишется `Result`, если он получен,
иначе — статус сообщения или категория ошибки. Полный XML остаётся в `payload`.

### D6. Сценарий привязки

```
1. SendMessageRequest(PostBindPartnerWithPhoneRequest) → message_id
2. GetMessageRequest(message_id) → Message/PostBindPartnerWithPhoneResponse/Id → application_id
3. SendMessageRequest(GetBindPartnerStatusRequest(application_id)) → status_message_id
4. GetMessageRequest(status_message_id) → Message/GetBindPartnerStatusResponse/Result
```

Шаги 2 и 4 при `ProcessingStatus=IN_PROGRESS` повторяют чтение того же сообщения.
При `ProcessingStatus=COMPLETED` проверяем вложенный ответ. Если `Result=IN_PROGRESS`,
очищаем `status_message_id`, возвращаемся к шагу 3 в `next_status_at`.
После рестарта с уже сохранённым `status_message_id` возобновляется шаг 4, а не 3.
`SmzPlatformError` с `Code` и `Message` при HTTP 200 — отказ без повторов:
`FAILED`, в аудите `PLATFORM_ERROR`, в `last_error` и `error_text` — `Code: Message`.

Retry (экспоненциальный backoff до `MAX_ATTEMPTS`): сеть, таймаут, HTTP != 200,
SOAP Fault, ошибки разбора XML. `FAILED` от ФНС (ProcessingStatus/Result) — терминально.
Неизвестный или пустой статус, отсутствие `MessageId`, пропущенный `Id` в ответе
привязки или `Result=COMPLETED` без `Inn` — `MALFORMED_RESPONSE` с ограниченными повторами.
`Inn` опционален в XSD, но для успешной привязки необходим по ТЗ. При успехе
`permissions` заменяется подтверждённым списком, даже если он пуст.

### D7. REST API

- `POST /api/users/bind`: ФИО, ИНН (опционально, сохраняется как requested_inn), телефон, права --> 202,
  заголовок `Location` указывает на `GET /api/users/by-id/{user_id}`
- `GET /api/users/by-id/{user_id}`: статус заявки на любой стадии, включая отказ
- `GET /api/users/{inn}`: подтверждённая запись либо заявка с requested_inn до подтверждения
- `requested_inn` — ввод клиента; `inn` — только подтверждённое значение из SOAP
- `inn_mismatch` явно показывает расхождение этих значений

### D8. Приватность и инфраструктура

Адрес внешнего SOAP-сервиса — в `.env` / переменных окружения; схема для запуска
не скачивается. Файлы задания и `.env` исключены из Git и контекста Docker.
Мини-эмулятор для локального прогона и тестов:
`tools/fake_fns.py`.

Деплой: `Dockerfile` + `docker-compose.yml` (app + postgres:16-alpine + встроенный
эмулятор; `SOAP_URL` по умолчанию → эмулятор, из `.env` — настроенный адрес). Работает и без
Docker: SQLite по умолчанию, PostgreSQL — через `DATABASE_URL`.
Переносимость: образы multi-arch (amd64/arm64), `extra_hosts: host.docker.internal:host-gateway`
(доступ к эмулятору на хосте и на Linux), различия ОС/шеллов (macOS/Linux/Windows,
PowerShell/cmd) описаны в README, раздел «Запуск на разных системах».

### D9. Тесты

pytest + pytest-asyncio + respx: лимитер, очередь, парсеры, конверты, конкурентный
доступ к БД, полный сценарий, отказы, ошибки контракта и аудит. Для проверки
PostgreSQL используется отдельная тестовая БД (`TEST_DATABASE_URL`); локально можно
поднять временный экземпляр пакетом `embedded-postgres`.

## История

- 15.12.2026 — анализ ТЗ, обсуждение архитектуры
- 16.12.2026 — реализация, тесты и smoke-прогон на SQLite
- 16.12.2026 — тесты и smoke-прогон на PostgreSQL 18.6 (embedded-postgres)
- 16.12.2026 — добавлен docker-compose; сборка и smoke проверены на colima (lima/vz);
  найден и исправлен keep-alive race (httpx `keepalive_expiry=1 c`)
- 18.12.2026 — после проверки стенда исправлен транспорт статуса и добавлены ответы
  `TAXPAYER_NOT_FOUND`, `ORDER_NOT_FOUND` в тесты. Успех на внешнем стенде ещё не проверен.
