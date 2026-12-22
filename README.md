# Сервис модерации объявлений

FastAPI, PostgreSQL, Redpanda и Redis. `true` означает нарушение: продавец не подтверждён, а у объявления нет фотографий.

## Запуск

Нужны Python 3.12+, Docker Compose и k6 для нагрузочного теста.

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d
pgmigrate -d db -t latest migrate
python -m load.seed --count 65000
```

Для Colima запускайте Compose с `PROMETHEUS_SCRAPE_HOST=host.lima.internal`. Для Docker на Linux можно указать `PROMETHEUS_SCRAPE_HOST=docker-host`.
Дождитесь статуса `healthy` у PostgreSQL и Redpanda. Контейнер `kafka-init` создаёт топики и завершается с кодом `0`.
Если `pgmigrate` на macOS не находит `libpq`, выполните `pip install --force-reinstall psycopg2-binary==2.9.13`.

Откройте три терминала в корне проекта. Активируйте `.venv` в каждом и запустите:

```sh
python -m uvicorn main:app --no-access-log
```

```sh
METRICS_HOST=127.0.0.1 python -m workers.relay
```

```sh
METRICS_HOST=127.0.0.1 python -m workers.moderation
```

В Linux с `docker-host` укажите `--host 0.0.0.0` для API и `METRICS_HOST=0.0.0.0` для фоновых процессов, чтобы Prometheus в Docker видел их порты. Второй воркер можно запустить с `METRICS_PORT=8003`: `KAFKA_GROUP_ID` должен совпадать у всех воркеров. `SIGTERM` даёт закончить текущую обработку и подтвердить offset.

## API

[OpenAPI](http://127.0.0.1:8000/docs)

| Метод | Путь | Результат |
| --- | --- | --- |
| POST | `/predict` | JSON boolean по данным объявления из запроса |
| POST | `/simple_predict` | JSON boolean по `item_id` |
| POST | `/async_predict` | `202` и `task_id` |
| GET | `/moderation_result/{task_id}` | `pending`, `completed` или `failed` |
| POST | `/close` | `204`, объявление закрыто |
| GET | `/health/live`, `/health/ready` | Состояние API и зависимостей |

```sh
curl -sS -X POST http://127.0.0.1:8000/simple_predict \
  -H 'Content-Type: application/json' -d '{"item_id":1000002}'
task_id=$(curl -fsS -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' -d '{"item_id":1000002}' \
  | python -c 'import json, sys; print(json.load(sys.stdin)["task_id"])')
curl -sS "http://127.0.0.1:8000/moderation_result/$task_id"
```

Для `/predict` нужны `seller_id`, `is_verified_seller`, `item_id`, `name`, `description`, `category` и `images_qty`. Остальные POST-запросы принимают только `{"item_id": …}`. Неверный запрос возвращает `400`, отсутствующая запись — `404`. При перегрузке модели API возвращает `503` с `Retry-After`, при таймауте модели — `503`.

`/simple_predict` проверяет Redis до подключения к PostgreSQL. При промахе один JOIN читает объявление и продавца. TTL результата — 120 секунд: этого хватает для повторных обращений и ограничивает срок хранения устаревшего ответа. `/close` помечает объявление закрытым, удаляет результаты задач и инвалидирует ключ Redis. Если Redis недоступен при закрытии, старый ключ после восстановления может прожить до конца TTL. Пока Redis недоступен, API работает с PostgreSQL, readiness возвращает `degraded`.

## Очередь и cron

API сохраняет задачу и событие outbox в одной транзакции. Relay отправляет события в `moderation.requests`. Воркер сохраняет результат и метку обработки, затем подтверждает Kafka offset. Временные ошибки повторяются с задержкой и jitter. После последней попытки событие уходит в `moderation.dlq`. FastAPI пишет в аудит постановку задачи и выдачу завершённого результата. Заголовок `X-Trace-Id` связывает запрос, outbox, Kafka и логи.

```sh
python -m jobs.monitor_queue
python -m jobs.cleanup
```

Пример `crontab` (укажите путь к репозиторию):

```cron
* * * * * cd /path/to/moderation-api && .venv/bin/python -m jobs.monitor_queue
0 3 * * * cd /path/to/moderation-api && .venv/bin/python -m jobs.cleanup
```

Монитор считает ожидающие и зависшие задачи. Очистка удаляет опубликованные события и метки обработки старше 7 дней. PostgreSQL advisory lock не даёт запустить две очистки одновременно. Relay и воркер рассчитаны на перезапуск после остановки процесса.

## Настройки

| Переменные | Значения по умолчанию |
| --- | --- |
| `DATABASE_URL`, `DB_TIMEOUT`, `DB_POOL_SIZE` | `postgresql://postgres:postgres@127.0.0.1:5435/hw`, 1 с, 12 |
| `REDIS_URL`, `REDIS_TIMEOUT`, `CACHE_TTL` | `redis://127.0.0.1:6379/0`, 0,08 с, 120 с |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_DLQ_TOPIC`, `KAFKA_GROUP_ID` | `127.0.0.1:9092`, `moderation.requests`, `moderation.dlq`, `moderation-workers` |
| `MODEL_DELAY`, `MODEL_ERROR_RATE`, `MODEL_TIMEOUT` | 0,025 с, 0, 0,2 с |
| `MODEL_CONCURRENCY`, `MODEL_QUEUE_TIMEOUT` | 8, 0,02 с |
| `QUEUE_STUCK_SECONDS`, `CLEANUP_RETENTION_DAYS` | 300 с, 7 дней |

## Тесты

```sh
pytest -m 'not integration'
TEST_DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:5435/hw \
TEST_REDIS_URL=redis://127.0.0.1:6379/15 pytest -m integration
```

Unit-тестам не нужны контейнеры. Интеграционные тесты используют мигрированную БД; фикстуры откатывают транзакции и удаляют свои Redis-ключи. Kafka в тестах подменяется моками.

## Мониторинг и нагрузка

[Метрики API](http://127.0.0.1:8000/metrics) · [Цели Prometheus](http://127.0.0.1:9090/targets) · [Алерты](http://127.0.0.1:9090/alerts) · [Grafana](http://127.0.0.1:3000/d/moderation-api/moderation-api) · [SLO](SLO.md)

```sh
MODE=cold RATE=80 DURATION=20s ID_START=1000001 k6 run load/k6.js
MODE=warm RATE=80 DURATION=20s ID_START=1030001 k6 run load/k6.js
```

k6 выдаёт запросы с постоянной скоростью. Холодный сценарий берёт новый ID на каждый запрос, тёплый использует 20 заранее прогретых ID. Для каждого холодного прогона нужен свободный диапазон ID длиной хотя бы `RATE × DURATION`. `SUMMARY_PATH` сохраняет JSON отчёта.

Локальный прогон: один процесс API, Colima с 2 CPU и 2 ГБ, каждый профиль длился 20 секунд.

| Кэш | Запросов/с | Ответов | p95, мс | 5xx |
| --- | ---: | ---: | ---: | ---: |
| Холодный | 80 | 1 601 | 30,53 | 0% |
| Тёплый | 80 | 1 601 | 3,79 | 0% |
| Холодный | 240 | 4 800 | 29,03 | 0% |
| Холодный | 400 | 8 001 | 46,30 | 20,0% |
| Тёплый | 400 | 8 001 | 1,79 | 0% |

Пропущенных итераций нет. При 400 запросах/с на холодном кэше модель обработала около 320 запросов/с. Остальные 1 600 запросов вернули `503` из-за ограничения параллельных вызовов. На тёплом кэше обращения к модели не понадобились.

[Отчёты k6](evidence/load) · [Снимок Grafana](evidence/grafana.jpg) · [Сработавший алерт](evidence/alert.jpg) · [Сквозной trace](evidence/trace.json) · [Видео](evidence/demo.mp4)
