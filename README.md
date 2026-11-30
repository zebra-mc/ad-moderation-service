# Сервис модерации объявлений

HTTP API на FastAPI, которое по данным объявления определяет, есть ли в нем нарушение.

## Технологии

- Python 3.12+
- FastAPI
- Pydantic
- PostgreSQL 16
- asyncpg
- pytest

## Установка

```
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Команда активации приведена для PowerShell. В CMD: `.venv\Scripts\activate.bat`. На Linux и macOS: `source .venv/bin/activate`.

## База данных

Для запуска нужен Docker с Docker Compose. Из корня проекта:

```
docker compose up -d --wait postgres
pgmigrate -d db -t latest migrate
```

Если установленная версия Compose не поддерживает `--wait`, выполните `docker compose up -d` и дождитесь статуса `healthy` в `docker compose ps` перед запуском миграции.

PostgreSQL доступен на `localhost:5435`, база `hw`, пользователь и пароль `postgres`. Это настройки для локальной разработки. При необходимости адрес подключения приложения можно изменить через переменную окружения `DATABASE_URL`, а подключение для миграций в `db/migrations.yml`.

В БД две таблицы: `users` и `items`. Один пользователь может иметь несколько объявлений. Поле `items.seller_id` ссылается на `users.id`. При удалении пользователя удаляются и его объявления. Идентификаторы генерируются БД.

## Запуск

```
fastapi dev
```

Документация Swagger UI: http://127.0.0.1:8000/docs

## Тесты

Интеграционные тесты используют отдельный контейнер `postgres-test`, базу `hw_test`, порт `5436` и том `pg_test_data`. Рабочая БД `hw` не используется. Из корня проекта с активированным виртуальным окружением:

```
docker compose --profile test up -d --wait postgres-test
pgmigrate -d db -c "dbname=hw_test user=postgres host=localhost port=5436 password=postgres" -t latest migrate
python -m pytest -q
python -m pytest -q
```

Если Compose не поддерживает `--wait`, используйте `docker compose --profile test up -d postgres-test` и дождитесь `healthy` (`docker compose --profile test ps`). Для тестов применяется та же SQL-миграция, что и для рабочей БД; изменяется только строка подключения. При необходимости тестовый DSN можно задать переменной `TEST_DATABASE_URL`; тесты прервутся до записи данных, если имя подключенной БД не `hw_test`. Переменная `DATABASE_URL` на выбор тестовой БД не влияет.

Интеграционные тесты создают свои записи с автоматически сгенерированными ID и удаляют их после каждого теста. Проверить код без запущенной БД можно командой:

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
docker-compose.yml          PostgreSQL
db/                         конфигурация и SQL-миграции
database.py                 пул соединений с БД
domain.py                   внутренняя модель PredictionData
routers/moderation.py       обработчики /predict и /simple_predict
services/moderation.py      правила модерации и предсказание по ID
repositories/moderation.py  параметры правил (хранятся в памяти)
repositories/users.py       создание пользователей
repositories/items.py       создание объявлений и получение данных для предсказания
schemas/advertisement.py    Pydantic-модель объявления
tests/                      тесты
hw2/                        ДЗ 2: asyncio и потоки, тесты запускаются из папки каждой задачи
```

Для остановки обоих контейнеров: `docker compose --profile test down`. Данные сохраняются в томах `pg_data` и `pg_test_data`. Не добавляйте `-v`, если хотите сохранить данные.
