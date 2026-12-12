# Сервис модерации объявлений

HTTP API на Python и FastAPI. `/predict` и `/simple_predict` возвращают
`true` или `false`: **`true` означает, что в объявлении есть нарушение**.

Правило модерации:

| Продавец подтверждён | Изображения | Есть нарушение |
| --- | --- | --- |
| Да | Любое допустимое количество | `false` |
| Нет | Одно или больше | `false` |
| Нет | Нет | `true` |

## Установка и запуск

Нужны Python 3.12+, Docker Compose и pg_config для сборки psycopg2.
В Ubuntu для сборки установите libpq-dev, python3-dev и build-essential.
Все команды выполняются из папки проекта.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
./docker/redpanda/create_topics.sh
mkdir -p logs
```

Запустите каждый процесс в отдельном терминале с активной .venv.

```sh
fastapi dev main.py
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

API доступен по адресу <http://127.0.0.1:8000>, интерактивная документация -
<http://127.0.0.1:8000/docs>.

Если на macOS `pgmigrate` сообщает об отсутствующей `libpq`, переустановите драйвер:

```sh
python -m pip install --force-reinstall psycopg2-binary==2.9.13
```

PostgreSQL доступен на `localhost:5435`, база - `hw`, пользователь и пароль -
`postgres`. Адрес подключения сервиса можно изменить через `DATABASE_URL`.

## Фоновая модерация

Redpanda слушает `localhost:9092`. Адрес для relay и воркера можно изменить
через `KAFKA_BOOTSTRAP_SERVERS`. [Redpanda Console](http://localhost:8080).

Укажите ID существующего объявления.

```sh
curl -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id":10}'
```

API сохраняет задачу и событие в одной транзакции и отвечает
`{"task_id":1,"status":"pending"}`. Подставьте полученный task_id в запрос.

```sh
curl http://127.0.0.1:8000/moderation_result/1
```

Relay отправляет события в `moderation.requests`. Воркер пропускает дубли
по event_id. При успехе статус меняется на `completed`, результат лежит в
`is_violation`. При постоянной ошибке или после трёх неудачных попыток
воркер отправляет сообщение в `moderation.requests.dlq` и сохраняет
статус `failed` с причиной в `error_message`.

## Три воркера

Запустите `python -m jobs.moderation_worker` в трёх терминалах.
В [Consumer Groups](http://localhost:8080/groups/moderation-worker)
у группы `moderation-worker` три участника. Каждый получил по одной партиции.

![Распределение партиций в Redpanda Console](docs/consumer-groups.png)

Порядок публикации в Kafka для одного объявления сохраняется. Ключ сообщения
равен `item_id`, поэтому при неизменном числе партиций все его задачи попадают
в одну партицию. В группе её читает один воркер и обрабатывает сообщения
последовательно. Если работают несколько relay, порядок публикации может
отличаться от порядка создания задач в БД.

При SIGTERM или SIGINT воркер завершает текущее сообщение, подтверждает
offset, закрывает consumer и producer и выходит.

## Аудит и мониторинг

При перезапуске сразу после ответа запись в `logs/predictions.jsonl` может
потеряться, потому что BackgroundTasks выполняется в процессе API.
Задачи модерации и события сохраняются в PostgreSQL до ответа клиенту,
поэтому после перезапуска обработка продолжится.

Для разовой проверки выполните `python -m jobs.moderation_monitor`.
Для настройки cron замените /opt/moderation-api в
`jobs/crontab.example` на путь к проекту и добавьте обе строки через `crontab -e`.
Каждые 5 минут метрики пишутся в `logs/moderation_monitor.log`. Если задача ждёт
больше 10 минут, монитор выставляет `alert: true`.

В 03:00 каждый день `python -m jobs.outbox_cleanup` удаляет события outbox,
опубликованные больше суток назад, и записи processed_events старше 7 дней.
Если другой экземпляр уже держит блокировку PostgreSQL, скрипт сразу выходит.

## Предсказание по идентификатору

`POST /simple_predict` принимает только `item_id` - целое число от 1 до 2147483647.
Данные объявления и продавца читаются из PostgreSQL одним JOIN-запросом.

```sh
curl -X POST http://127.0.0.1:8000/simple_predict \
  -H 'Content-Type: application/json' \
  -d '{"item_id":10}'
```

Для существующего объявления ответ - JSON boolean, для отсутствующего - `404`.
Таблицы связаны внешним ключом `items.seller_id → users.id`.

## Запрос

Все семь полей обязательны. Тело запроса - JSON-объект.

| Поле | Тип | Валидация |
| --- | --- | --- |
| `seller_id` | `int` | Больше нуля |
| `is_verified_seller` | `bool` | JSON `true` или `false` |
| `item_id` | `int` | Больше нуля |
| `name` | `str` | Непустая строка после удаления пробелов по краям |
| `description` | `str` | Непустая строка после удаления пробелов по краям |
| `category` | `int` | Больше нуля |
| `images_qty` | `int` | Ноль или больше |

Типы проверяются строго: `"1"`, `1.0` и `true` не принимаются вместо целого числа,
а `0`, `1` и `"false"` - вместо булева значения. `null` и дополнительные поля
запрещены.

```sh
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":10,"name":"Велосипед","description":"Городской велосипед","category":2,"images_qty":0}'
```

Ответ с кодом `200`:

```json
true
```

При `is_verified_seller: true` или `images_qty: 1` ответ будет `false`.

## Статусы и ошибки

- `200` - успешный прогноз, тело ответа содержит только JSON boolean.
- `400` - отсутствуют обязательные поля, неверны типы или значения, повреждён JSON.
  Тело содержит `detail`: список ошибок с полями `loc`, `msg` и `type`.
- `404` - объявление не найдено: `{"detail":"Item not found"}`.
- `500` - неожиданная ошибка сервиса или репозитория. Ответ:
  `{"detail":"Internal server error"}`. Подробности ошибки записываются в журнал
  сервера.

`GET /` возвращает `{"message":"Hello World"}`.

## Архитектура

```text
main.py                      приложение и обработчики ошибок
routers/predict.py           HTTP-обработчик и внедрение зависимости сервиса
schemas/prediction.py        модели входных данных и ошибок
services/moderation.py       бизнес-правило и сохранение результата
repositories/predictions.py  интерфейс хранилища и реализация в памяти
repositories/users.py        создание и чтение пользователей
repositories/items.py        создание, чтение и JOIN объявлений с продавцами
database.py                  подключение к PostgreSQL
db/                          конфигурация и SQL-миграции
tests/                      тесты API, сервиса и репозитория
```

Пользователи и объявления хранятся в PostgreSQL. Правило модерации остаётся
в сервисе. Последние результаты предсказаний сохраняются в памяти процесса.

## Тесты

```sh
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw python -m pytest -q
```

Тесты БД используют транзакции с откатом. Без `TEST_DATABASE_URL` запускаются
только тесты, которым не нужен PostgreSQL.
