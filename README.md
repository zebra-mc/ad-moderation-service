# Сервис модерации объявлений

HTTP API на FastAPI, которое по данным объявления определяет, есть ли в нем нарушение.

## Технологии

- Python 3.12+
- FastAPI
- Pydantic
- PostgreSQL 16
- asyncpg
- Kafka (Redpanda) и aiokafka
- pytest

## Установка

```
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Команда активации приведена для PowerShell. В CMD: `.venv\Scripts\activate.bat`. На Linux и macOS: `source .venv/bin/activate`.

## Запуск зависимостей

Для запуска нужен Docker с Docker Compose. Из корня проекта:

```
docker compose up -d --wait
pgmigrate -d db -t latest migrate
sh docker/redpanda/create_topics.sh
```

Если установленная версия Compose не поддерживает `--wait`, выполните `docker compose up -d` и дождитесь статуса `healthy` в `docker compose ps` перед запуском миграции.

PostgreSQL доступен на `localhost:5435`, база `hw`, пользователь и пароль `postgres`. Это настройки для локальной разработки. При необходимости адрес подключения приложения можно изменить через переменную окружения `DATABASE_URL`, а подключение для миграций в `db/migrations.yml`.

В первой миграции создаются таблицы `users` и `items`. Один пользователь может иметь несколько объявлений. Поле `items.seller_id` ссылается на `users.id`. При удалении пользователя удаляются и его объявления. Идентификаторы генерируются БД.

Вторая миграция создает `moderation_results`, `outbox` и `processed_events`. У `moderation_results.item_id` нет внешнего ключа на `items`: если объявление удалили до обработки, задача должна остаться в БД и получить статус `failed`.

Kafka доступна на `localhost:9092`, Redpanda Console на http://localhost:8080. Адрес брокера можно задать через `KAFKA_BOOTSTRAP`. В Windows скрипт создания топиков можно запустить из Git Bash или выполнить две команды вручную:

```sh
docker compose exec -T redpanda rpk topic create moderation.requests -p 3
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1
```

Если топики уже существуют, повторно создавать их не нужно.

## Запуск

В трех отдельных терминалах из корня проекта с активированным виртуальным окружением:

```sh
python -m uvicorn main:app
```

```sh
python -m jobs.outbox_relay
```

```sh
python -m jobs.moderation_worker
```

Документация Swagger UI: http://127.0.0.1:8000/docs

## Асинхронная модерация

`POST /async_predict` принимает `item_id` (целое число от 1 до 2^63 - 1) и создает задачу и событие outbox в одной транзакции. При отсутствии объявления возвращается 404, при ошибке валидации 400. В обработчике нет обращения к Kafka и вызова предсказания.

Пример тела запроса (нужно подставить ID существующего объявления):

```json
{"item_id": 1}
```

Ответ `202 Accepted`:

```json
{"task_id": 1, "status": "pending"}
```

`GET /moderation_result/1` возвращает состояние задачи. Пример после обработки:

```json
{
  "task_id": 1,
  "status": "completed",
  "is_violation": true,
  "error_message": null
}
```

У задачи три статуса: `pending` (оба поля результата равны `null`), `completed` (есть булев результат), `failed` (есть текст ошибки). Для отсутствующей задачи возвращается 404, для невалидного ID 400.

Relay читает неопубликованные события под `FOR UPDATE SKIP LOCKED`, отправляет их в `moderation.requests` и проставляет `published_at` после подтверждения Kafka. Ключ сообщения равен `item_id` в виде строки. Если отправка не удалась, транзакция откатится, relay попробует снова.

Воркер читает топик в группе `moderation-worker`. Для защиты от дублей вставка в `processed_events` и сохранение результата происходят в одной транзакции. Offset коммитится вручную после обработки. Временные ошибки повторяются до трех попыток с backoff: базовая задержка начинается с 0.5 секунды, ограничена 10 секундами, сверху добавляется jitter от 0 до 0.5 секунды. Постоянные ошибки не повторяются. При окончательной ошибке воркер записывает `failed` и отправляет сообщение в `moderation.requests.dlq`. Если не удалось записать результат или отправить DLQ, offset не коммитится. При сбое между подтверждением Kafka и коммитом БД возможны дубли в топиках, это нормально для at-least-once.

## Аудит предсказаний

После успешных ответов `/predict` и `/simple_predict` через `BackgroundTasks` дописывается строка в `logs/predictions.jsonl`. При аварийном перезапуске сразу после ответа аудит-запись может потеряться, поскольку задача хранится в памяти процесса. Для модерации такой вариант не подходит: задача должна пережить перезапуск, поэтому она сохраняется вместе с событием outbox в PostgreSQL.

## Мониторинг

Один запуск скрипта:

```sh
python -m jobs.moderation_monitor
```

В `logs/moderation_monitor.log` появляется строка JSON с количеством pending-задач, возрастом самой старой, количеством неопубликованных событий outbox, возрастом самого старого из них и числом failed-задач за последний час. Если pending-задача ждет больше 600 секунд, `alert` равен `true`. Если БД недоступна, записывается `ok: false` и причина ошибки.

Для запуска по расписанию на Linux или macOS создать папку `logs`, заменить пути в `jobs/crontab.example` на абсолютные пути к проекту и его виртуальному окружению, затем добавить строку из примера через `crontab -e`. Периодичность 5 минут, от наложения запусков защищает `fcntl.flock`. В Windows для мониторинга понадобится WSL или другое Linux-окружение (с доступом к БД).

## Тесты

Интеграционные тесты используют отдельный контейнер `postgres-test`, базу `hw_test`, порт `5436` и том `pg_test_data`. Рабочая БД `hw` не используется. Из корня проекта с активированным виртуальным окружением:

```
docker compose --profile test up -d --wait postgres-test
pgmigrate -d db -c "dbname=hw_test user=postgres host=localhost port=5436 password=postgres" -t latest migrate
python -m pytest -q
python -m pytest -q
```

Если Compose не поддерживает `--wait`, используйте `docker compose --profile test up -d postgres-test` и дождитесь `healthy` (`docker compose --profile test ps`). Для тестов применяется та же SQL-миграция, что и для рабочей БД; изменяется только строка подключения. При необходимости тестовый DSN можно задать переменной `TEST_DATABASE_URL`; тесты прервутся до записи данных, если имя подключенной БД не `hw_test`. Переменная `DATABASE_URL` на выбор тестовой БД не влияет.

Интеграционные тесты создают свои записи с автоматически сгенерированными ID и удаляют их после каждого теста. Kafka в тестах не нужна: producer и consumer заменяются моками. Для relay и мониторинга используются временные таблицы, чтобы не менять посторонние записи в тестовой БД. Проверить код без запущенной БД можно командой:

```
python -m pytest -m "not integration"
```

## Логика предсказания

`POST /predict` и `GET /simple_predict` возвращают одно булево значение:

- `true` - нарушение найдено;
- `false` - нарушения нет.

Правила:

1. Объявление подтвержденного продавца всегда без нарушений.
2. Объявление неподтвержденного продавца без нарушений, если в нем есть хотя бы одно изображение.
3. Объявление неподтвержденного продавца без изображений считается нарушением.

Для `POST /predict` все поля обязательные, типы проверяются строго: например, строка `"1"` не принимается вместо числа, а `1` или `"true"` вместо булева значения. Дополнительно `seller_id` и `item_id` должны быть больше 0, `name` не может быть пустым, `images_qty` не может быть отрицательным.

Для `GET /simple_predict` нужен ровно один положительный целочисленный query-параметр `item_id` в диапазоне BIGINT. Повторение `item_id` приводит к ответу `400`, даже если оба значения одинаковы. Остальные данные получаем одним запросом с JOIN и передаем тому же методу предсказания. Поле `violations_qty` хранится в БД, но не используется в текущих правилах модерации.

Пул `asyncpg` создается при первом обращении к БД, переиспользуется в течение жизни приложения и закрывается при его остановке через lifespan. `/predict` не требует подключения к PostgreSQL. SQL-запрос для предсказания по-прежнему один (`SELECT ... JOIN`). Pydantic проверяет входной HTTP-запрос, а сервис и репозиторий работают с внутренней моделью `PredictionData`.

## Пример запроса /predict

```json
{
  "seller_id": 1,
  "is_verified_seller": false,
  "item_id": 100,
  "name": "Велосипед",
  "description": "Горный велосипед в хорошем состоянии",
  "category": 3,
  "images_qty": 0
}
```

Ответ `200 OK`:

```json
true
```

## Пример запроса /simple_predict

Добавим пользователя и объявление через psql:

```
docker compose exec postgres psql -U postgres -d hw
```

```sql
WITH seller AS (
    INSERT INTO users (first_name, last_name, is_verified)
    VALUES ('Ivan', 'Ivanov', FALSE)
    RETURNING id
)
INSERT INTO items (seller_id, name, description, category, images_qty)
SELECT id, 'Bike', 'Mountain bike', 3, 0 FROM seller
RETURNING id;
```

Выйдем из psql командой `\q`. Подставим полученный ID вместо `1` в запросе (при первом заполнении пустой базы он обычно равен 1):

```
GET /simple_predict?item_id=1
```

Ответ `200 OK`:

```json
true
```

## Коды ответа

- `200` - предсказание выполнено, в теле `true` или `false`;
- `400` - некорректные входные данные, в теле `detail` со списком ошибок (без исходных входных данных);
- `404` - объявление не найдено (`/simple_predict`), в теле `{"detail": "Item not found"}`;
- `500` - внутренняя ошибка сервера, в теле `{"detail": "Internal Server Error"}`.

## Структура

```
main.py                     приложение, роутер, обработчики ошибок
docker-compose.yml          PostgreSQL, Redpanda и Redpanda Console
db/                         конфигурация и SQL-миграции
database.py                 пул соединений с БД
domain.py                   внутренняя модель PredictionData
routers/moderation.py       HTTP-обработчики модерации
services/moderation.py      правила модерации, предсказание и создание задач
services/audit.py           запись аудит-лога
repositories/moderation.py  параметры правил (хранятся в памяти)
repositories/users.py       создание пользователей
repositories/items.py       создание объявлений и получение данных для предсказания
repositories/moderation_tasks.py  задачи и обработанные события
repositories/outbox.py      запись и чтение outbox
schemas/                    Pydantic-модели
jobs/                       relay, worker, мониторинг и пример crontab
docker/redpanda/            создание топиков
tests/                      тесты
hw2/                        ДЗ 2: asyncio и потоки, тесты запускаются из папки каждой задачи
```

Для остановки контейнеров: `docker compose --profile test down`. Данные сохраняются в томах `pg_data`, `pg_test_data` и `redpanda_data`. Не добавляйте `-v`, если хотите сохранить данные.
