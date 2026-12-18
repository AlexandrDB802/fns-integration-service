# Сервис интеграции с ФНС (эмулятор)

Микросервис-адаптер между внутренним REST API и SOAP-сервисом ФНС (эмулятором):
принимает данные самозанятого (НП НПД), инициирует привязку к Партнёру, асинхронно
опрашивает статусы, сохраняет полный аудит SOAP-обмена и соблюдает rate-лимиты
через обязательную очередь.

## Содержание

- [Стек](#стек)
- [Архитектура](#архитектура)
- [Сценарий привязки](#сценарий-привязки)
- [Очередь и лимиты](#очередь-и-лимиты)
- [База данных](#база-данных-чистый-sql)
- [REST API](#rest-api)
- [Запуск](#запуск)
- [Мини-эмулятор ФНС](#мини-эмулятор-фнс)
- [Тесты](#тесты)
- [Пример SQL: история обмена по пользователю](#пример-sql-история-обмена-по-пользователю)
- [Примечания по требованиям ТЗ](#примечания-по-требованиям-тз)

## Стек

- **Python 3.10+**, FastAPI + uvicorn
- **Чистый SQL без ORM** (требование вакансии): asyncpg (PostgreSQL) / aiosqlite (SQLite)
- **httpx** — SOAP-клиент с ручным формированием XML (без zeep)
- **asyncio-очередь + сканнер по БД** — фоновый контур без Celery/Redis
- **pytest + pytest-asyncio + respx** — тесты с моками SOAP

## Архитектура

Слои (жёсткое разделение ответственности):

| Слой | Каталог | Ответственность |
|---|---|---|
| API | `app/api/` | REST-роутеры и pydantic-схемы |
| Сервисы | `app/services/` | сценарий привязки (state machine), аудит, фоновый раннер |
| SOAP | `app/soap/` | XML-конверты, HTTP-клиент, парсер ответов и Fault'ов |
| Очередь | `app/queue/` | rate-limiter (общий бакет) и очередь с дедупликацией |
| БД | `app/db/` | пул соединений, SQL-миграции, репозитории (чистый SQL) |

Поток данных:

```
Клиент --REST--> POST /api/users/bind --> БД (users: PENDING)
                     |
                     v (put_nowait в event loop)
              очередь (дедуп) --> воркеры --> SOAP-клиент --> эмулятор ФНС
                                              |                  |
                                              v                  v
                        БД: integration_audit_log (raw XML запросов И ответов)
Сканнер (тик 2 c) --> выбирает пользователей с наступившим next_poll_at --> очередь
```

Ключевая идея: **состояние сценария живёт в БД** (статус, идентификаторы и сроки), а не в
памяти. Сканнер раз в несколько секунд находит, кому пора делать следующий шаг, и
ставит задачу в очередь; воркеры исполняют ровно один шаг сценария. Поэтому рестарт
процесса не теряет незавершённые привязки — после подъёма всё продолжается само.

## Сценарий привязки

Обе бизнес-операции передаются в `SendMessageRequest/Message`. Внешний эмулятор
отклоняет `GetBindPartnerStatusRequest` непосредственно в `SOAP Body`.

| Шаг | SOAP-запрос | Что сохраняем из ответа |
|---|---|---|
| 1 | `SendMessageRequest` с `PostBindPartnerWithPhoneRequest` | Первый `MessageId` → `message_id`, статус `IN_PROGRESS` |
| 2 | `GetMessageRequest(message_id)` | `Message/PostBindPartnerWithPhoneResponse/Id` → `application_id` |
| 3 | `SendMessageRequest` с `GetBindPartnerStatusRequest/Id` | Новый `MessageId` → `status_message_id` |
| 4 | `GetMessageRequest(status_message_id)` | `Message/GetBindPartnerStatusResponse`: `Result`, `Inn`, `Permissions`, `ProcessingTime` (полный XML в аудите) |

`ProcessingStatus` относится к сообщению, а `Result` — к заявке. На шагах 2 и 4
`ProcessingStatus=IN_PROGRESS` означает «прочитать то же сообщение позже».
`ProcessingStatus=COMPLETED` разрешает разобрать `Message`, но не подтверждает привязку.
Если на шаге 4 `Result=IN_PROGRESS`, сервис освобождает `status_message_id` и ждёт срока
нового шага 3. После рестарта сохранённый `status_message_id` позволяет сразу продолжить
шаг 4 без повторной отправки бизнес-запроса. Минимум при успехе — **4 SOAP-вызова и 8 записей аудита**.

- ФИО, нормализованный телефон и `requested_inn` приходят из REST-запроса
  и сохраняются сразу. `requested_inn` не является подтверждением личности.
- **Подтверждённый `inn` заполняется только после успешного ответа SOAP** (поле
  `Inn` из `GetBindPartnerStatusResponse`). До подтверждения заявку можно найти
  по ID или по `requested_inn` через `GET /api/users/{inn}`.
- `permissions` до завершения и при отказе — запрошенные права. При `COMPLETED`
  они заменяются списком из ответа ФНС. Если нет `Permissions`, сохраняется `[]`.
- Вместо ожидаемого результата в `Message` может прийти `SmzPlatformError`.
  При HTTP 200 сервис завершает заявку как `FAILED` без повторов, сохраняет
  `Code: Message` в `last_error` и в аудите (`PLATFORM_ERROR`, `error_text`).
  Например: `ORDER_NOT_FOUND: Заявка на привязку не найдена`.
- Неверный тип ответа, отсутствующий или неизвестный статус, ответ привязки без `Id`
  или `Result=COMPLETED` без `Inn` — ошибки контракта.
  Они попадают в аудит как `MALFORMED_RESPONSE` и обрабатываются как ошибки XML.
- Ошибки сети, таймауты, HTTP != 200, SOAP Fault и ошибки разбора XML —
  retry с экспоненциальным backoff (до `MAX_ATTEMPTS` попыток, затем `FAILED`);
  каждая попытка (запрос и ответ) фиксируется в аудит-логе.
- HTTP 429 обрабатывается отдельно: поддерживаются числовой и HTTP-date варианты
  `Retry-After`; пауза сохраняется в аудите и действует для всего SOAP-стенда.
- `ProcessingStatus=FAILED` и `Result=FAILED` терминальны, без retry.

## Очередь и лимиты

Трактовка ТЗ (зафиксирована в `docs/architecture_decisions.md`):

- **Общий бакет поллинга**: `GetMessageRequest` + `GetBindPartnerStatusRequest`
  суммарно — не чаще **1 запроса в 5 секунд** (`POLL_SHARED_INTERVAL_SECONDS`).
  `SharedPollRateLimiter` отсчитывает интервал от завершения предыдущего шага,
  а после запуска процесса — от старта лимитера. Задержка записи аудита не сокращает
  интервал между отправками. В лимит входят шаги **2, 3 и 4**, включая все повторы.
  Исключение — только первичная отправка привязки (шаг 1).
- **Лимит по заявке**: не чаще **5 запросов в час** по одной активной заявке —
  реализовано как минимальный интервал 12 минут (`APP_STATUS_INTERVAL_SECONDS=720`)
  между новыми запросами статуса (шаг 3). До отправки воркер условным `UPDATE`
  резервирует `next_status_at` и `next_poll_at`. После ошибки отправки задержка —
  максимум из 12 минут и времени backoff. После получения `MessageId` можно читать
  результат (шаг 4) по общему лимиту, не дожидаясь `next_status_at`. При таймауте
  чтения повторяется только `GetMessageRequest` с тем же `MessageId`.
- **Защита от дублей**: частичный уникальный индекс БД не допускает две активные
  заявки с одним нормализованным телефоном. Одинаковый повтор POST получает тот же
  ID и `Location`; конфликтующие данные возвращают `409`.
- **Очередь обязательна**: превышение лимита = ожидание, а не отказ.

**Запускать в одном процессе Uvicorn, в одной реплике.** `QUEUE_WORKERS` — число
асинхронных воркеров внутри процесса. Общий лимитер и дедупликация очереди хранятся
хранятся в памяти и не координируют несколько процессов; уникальный индекс БД
защищает активные заявки и между процессами. Если ФНС приняла первичный запрос, но `MessageId` не удалось сохранить,
повтор может создать ещё одну привязку: протокол не задаёт ключ идемпотентности.

## База данных (чистый SQL)

Миграции из `migrations/` применяются автоматически при старте для выбранной СУБД
(`app/db/migrations.py`, таблица `schema_migrations`). `002_async_status` добавляет
`status_message_id` и `next_status_at`, а `003_bind_limits` — `requested_inn`,
счётчик 429, `retry_at` аудита и уникальность активного телефона без удаления данных.
Запросы пишутся с плейсхолдерами `?` и автоматически преобразуются в `$1..$n`
для PostgreSQL (`app/db/database.py`).

**users**: `id`, `fio`, `requested_inn` (из REST, nullable), `inn` (nullable — только после SOAP), `phone`,
`status` (PENDING / IN_PROGRESS / COMPLETED / FAILED), `permissions` (JSON-массив),
`message_id`, `application_id`, `status_message_id`, `next_poll_at` (следующий шаг),
`next_status_at` (когда разрешён новый запрос статуса), `attempts`, `last_error`,
`created_at`, `updated_at`.

**integration_audit_log**: `id`, `created_at`, `direction` (OUTGOING / INCOMING),
`method_name` (SendMessageRequest / GetMessageRequest / GetBindPartnerStatusRequest),
`payload` (полный raw XML как есть), `related_user_id`, `related_message_id`
(MessageId / Id заявки), `http_status`, `soap_status`, `error_text`.

В `method_name` на шаге 3 указана операция `GetBindPartnerStatusRequest` для обоих
направлений, а `payload` содержит весь транспортный конверт. Запрос связан с `Id`
заявки, ответ — с выданным `MessageId`. Для `GetMessageRequest` в обеих строках
указан опрашиваемый `MessageId`. Только у первичного исходящего запроса его ещё нет.
Сохраняются полные XML, включая ошибочные
ответы. Если из-за сетевого сбоя ответа нет, у INCOMING пустой `payload` и заполнен
`error_text`.

## REST API

### POST /api/users/bind

Запуск привязки. Тело запроса: `fio` (обязательно), `inn` (опционально — сохраняется
как `requested_inn`), `phone`, `permissions` — непустой
список из перечня: `PAYMENT_INFORMATION`, `TAX_PAYMENT`, `INCOME_LIST`, `INCOME_SUMMARY`,
`CANCEL_INCOME`, `CANCEL_ANY_INCOME`, `TAXPAYER_UPDATE`, `PERMISSIONS_MGMT`,
`INCOME_REGISTRATION`. Пробелы по краям строк удаляются до проверки длины.
Ответ **202** содержит `id` и начальное состояние заявки; заголовок `Location`
указывает путь для проверки статуса. SOAP-вызовы выполняются в фоне.

```bash
curl -i -X POST http://127.0.0.1:8000/api/users/bind \
  -H 'Content-Type: application/json' \
  -d '{"fio":"Иванов Иван Иванович","phone":"+79990000001","permissions":["INCOME_LIST"]}'
```

### GET /api/users/by-id/{user_id}

Статус конкретной заявки по `id` из POST, в том числе `PENDING`, `IN_PROGRESS`
и `FAILED`. При ошибке смотрите `last_error`. **404** — такого `id` нет.

### GET /api/users/{inn}

Данные последней заявки по подтверждённому ИНН ФНС. Пока подтверждения нет,
поиск также возвращает заявку с таким `requested_inn`. Подтверждённая запись
не находится по другому, ошибочно заявленному ИНН. **404** — подходящей заявки нет.

## Запуск

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env   # указать SOAP_URL (адрес эмулятора — вне репозитория!)
uvicorn app.main:app --workers 1
```

Для PostgreSQL: `DATABASE_URL=postgresql://user:pass@localhost:5432/fns`
(миграции применятся автоматически, драйвер asyncpg). По умолчанию — SQLite,
нужна версия SQLite 3.35+ (поддержка `RETURNING`).

## Docker (docker compose)

Полный стенд одной командой — приложение + PostgreSQL + встроенный демо-эмулятор ФНС:

```bash
docker compose up -d --build
```

- `app` — http://localhost:8000 (FastAPI)
- `db` — PostgreSQL 16 (healthcheck `pg_isready`, volume `pgdata`)
- `emulator` — встроенный демо-эмулятор (`tools/fake_fns.py`) на :19191

По умолчанию `SOAP_URL` приложения в compose указывает на встроенный эмулятор
(`http://emulator:19191/soap`). Если в `.env` / окружении задан `SOAP_URL`, compose
подставит его — можно переключиться на реальный эмулятор ФНС.

Демо-прогон на встроенном эмуляторе (обычно 10–20 секунд без очереди;
оба сообщения готовы при первом чтении). Номер из примера предназначен для
локальной проверки; для внешнего стенда нужен зарегистрированный тестовый номер.

```bash
curl -i -X POST http://localhost:8000/api/users/bind -H 'Content-Type: application/json' \
  -d '{"fio":"Иванов Иван","phone":"+79990000001","permissions":["INCOME_LIST"]}'
curl http://localhost:8000/api/users/by-id/1      # подставьте путь из Location
curl http://localhost:8000/api/users/123456789012   # после завершения — COMPLETED
```

Остановить: `docker compose down` (с удалением данных: `docker compose down -v`).

### Запуск на разных системах

Compose-файл переносимый: образы `python:3.13-slim` и `postgres:16-alpine` multi-arch
(amd64/arm64), хостовых путей нет, связь сервисов — по DNS compose-сети.

**Требование:** Docker + **Compose v2** (`docker compose ...`). Старый `docker-compose` v1
не подойдёт — в spec-файле используется `depends_on.condition: service_healthy`.

| Система | Что нужно | Запуск |
|---|---|---|
| macOS (Intel / Apple Silicon) | Docker Desktop, Colima или OrbStack | `docker compose up -d --build` |
| Linux | docker engine + плагин `docker compose` (нативно, без VM) | `docker compose up -d --build` |
| Windows | Docker Desktop с WSL2-бэкендом (PowerShell, cmd или WSL) | `docker compose up -d --build` |

**Переопределение `SOAP_URL` зависит от шелла:**

```bash
# macOS / Linux (bash, zsh)
SOAP_URL=http://host.docker.internal:19191/soap docker compose up -d --build
```

```powershell
# Windows PowerShell
$env:SOAP_URL = "http://host.docker.internal:19191/soap"; docker compose up -d --build
```

```bat
:: Windows cmd
set SOAP_URL=http://host.docker.internal:19191/soap && docker compose up -d --build
```

Универсальный вариант — записать `SOAP_URL=...` в `.env` рядом с `docker-compose.yml`
(compose подхватывает его автоматически на любой ОС) или использовать `--env-file`.
Учтите: если `.env` уже есть (как в локальной разработке), его `SOAP_URL` перекрывает
дефолт — встроенный эмулятор останется не у дел; чтобы демо шло на встроенном,
укажите `SOAP_URL=http://emulator:19191/soap`.

**Если эмулятор запущен на хосте (не в compose):** адрес `host.docker.internal`
работает на macOS/Windows из коробки, а на Linux — благодаря строке
`extra_hosts: ["host.docker.internal:host-gateway"]` в `docker-compose.yml`.
Для этого случая: `SOAP_URL=http://host.docker.internal:19191/soap`.

**Порты:** 8000 (app) и 19191 (emulator) должны быть свободны на хосте — при конфликте
поменяйте левую часть маппинга в `docker-compose.yml` (например `"18000:8000"`).

## Мини-эмулятор ФНС

Для локального прогона без внешнего эмулятора:
`uvicorn tools.fake_fns:app --port 19191`, затем в `.env`:
`SOAP_URL=http://127.0.0.1:19191/soap`.

Эмулятор принимает только `SendMessageRequest` и `GetMessageRequest`. Прямой вызов
операции статуса возвращает HTTP 500 с SOAP Fault. Повторное чтение завершённого
сообщения не создаёт заявку и не меняет полученный результат.

- `MESSAGE_POLLS_TO_COMPLETE` — число чтений **каждого сообщения** до готовности (1).
- `STATUS_POLLS_TO_COMPLETE` — число **новых запросов статуса** до подтверждения
  (2 при самостоятельном запуске, 1 в Compose). При 2 второй запрос будет не раньше
  чем через 12 минут. Для быстрой демонстрации задайте 1 на эмуляторе.
- `UNREGISTERED_PHONE` — опциональный тестовый номер, на который эмулятор ответит
  `TAXPAYER_NOT_FOUND`. Для неизвестного `Id` он возвращает `ORDER_NOT_FOUND`.

Не уменьшайте интервалы при работе с внешним эмулятором.

## Тесты

```bash
pytest -q
```

Тесты проверяют API, очередь, XML, аудит, полный сценарий и отказы ФНС. Для проверки
Проверка часового лимита тест переводит часы между попытками и регистрирует отправки в `respx`.
Отдельно проверяются таймаут, HTTP 500, SOAP Fault, неверный ответ, медленная запись
аудита, конкурентное резервирование заявки, миграция и восстановление по второму
`MessageId`. Два ответа `SmzPlatformError` из `tests/fixtures/` воспроизводят ошибки
внешнего стенда независимо от локального эмулятора. Успешный ответ статуса моделируется
по XSD; отдельно проверяются 200 конкурентных POST, конфликты активных заявок,
429 с Retry-After в двух форматах, общая пауза и восстановление после рестарта.
Для тестов внешний SOAP-сервер не нужен.

По умолчанию используется временная SQLite. Для интеграционных проверок PostgreSQL
задайте `TEST_DATABASE_URL` **только для отдельной тестовой БД**: фикстура очищает
`integration_audit_log` и `users`. Изолированные тесты лимитов и конкурентной записи
SQLite используют собственные базы независимо от этой переменной.

```bash
TEST_DATABASE_URL=postgresql://user:pass@localhost:5432/fns_test pytest -q
```

## Пример SQL: история обмена по пользователю

По ИНН (PostgreSQL; для SQLite замените `$1` на `?`):

```sql
SELECT l.created_at, l.direction, l.method_name, l.related_message_id,
       l.http_status, l.soap_status, l.error_text, l.payload
FROM integration_audit_log AS l
JOIN users AS u ON u.id = l.related_user_id
WHERE u.inn = $1 OR (u.inn IS NULL AND u.requested_inn = $1)
ORDER BY l.created_at, l.id;
```

По id пользователя:

```sql
SELECT created_at, direction, method_name, related_message_id,
       http_status, soap_status, error_text, payload
FROM integration_audit_log
WHERE related_user_id = $1
ORDER BY created_at, id;
```

## Примечания по требованиям ТЗ

- Внешние адреса не публикуются. `.env`, `task.txt` и `task.pdf` исключены из Git
  и контекста Docker. Не включайте их и при ручной упаковке проекта в архив.
- ИНН в `POST /api/users/bind` сохраняется как `requested_inn`; подтверждённый `inn`
  записывается только из успешного ответа SOAP. До подтверждения доступны поиск
  по заявленному ИНН и `GET /api/users/by-id/{user_id}`.
- Трактовка лимитов и все архитектурные решения зафиксированы в
  `docs/architecture_decisions.md` (ADR).
- Прогресс по требованиям — в `docs/requirements_checklist.md`.
- Структура: `app/` (api, services, soap, queue, db), `migrations/`, `tests/`,
  `tools/` (мини-эмулятор), `docs/`.
