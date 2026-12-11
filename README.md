# Ad Moderation API
HTTP-сервис на FastAPI, который определяет, нарушает ли объявление правило модерации

## Правило модерации

- Если продавец подтверждён, объявление проходит проверку при любом допустимом количестве фотографий
- Если продавец не подтверждён, для прохождения проверки нужна хотя бы одна фотография

## Эндпоинты

### `GET /`

Возвращает `{"message": "Hello World"}`

### `POST /predict`

Принимает JSON. Все поля обязательны, типы проверяются строго

| Поле | Тип | Описание |
| --- | --- | --- |
| `seller_id` | `int` | Идентификатор продавца |
| `is_verified_seller` | `bool` | Подтверждён ли продавец |
| `item_id` | `int` | Идентификатор объявления |
| `name` | `str` | Название объявления |
| `description` | `str` | Описание объявления |
| `category` | `int` | Идентификатор категории |
| `images_qty` | `int` | Количество фотографий, от 0 |

Пример запроса:

```json
{
  "seller_id": 10,
  "is_verified_seller": false,
  "item_id": 20,
  "name": "Стул",
  "description": "Деревянный стул",
  "category": 3,
  "images_qty": 0
}
```

В примере ответ — `true`, потому что продавец не подтверждён и у объявления нет фотографий

| HTTP-код | Ответ |
| --- | --- |
| `200` | Одно JSON-значение: `true` — есть нарушение, `false` — нарушений нет |
| `400` | Запрос не прошёл валидацию. Ответ содержит описание ошибок |
| `500` | Во время предсказания произошла внутренняя ошибка |

## Структура проекта

- `main.py` — создаёт приложение FastAPI, подключает роутер и обрабатывает ошибки валидации
- `schemas/predict.py` — проверяет поля и типы
- `routers/predict.py` — принимает запрос /predict
- `services/predict.py` — решает, есть ли нарушение
- `repositories/prediction.py` — сообщает минимум фотографий: 1

## Установка и запуск

Из корневой папки проекта на macOS или Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
fastapi dev
```

Swagger UI доступен по адресу <http://127.0.0.1:8000/docs>.

## Тесты

Из корневой папки проекта с активированным `.venv`:

```bash
python -m pytest -q
```

- `tests/test_predict.py` проверяет эндпоинты через `TestClient`: оба результата модерации, неверные типы и отсутствующие поля, некорректное тело запроса и обработку сбоя сервиса
- `tests/test_prediction_service.py` проверяет правило модерации напрямую. Подставной репозиторий задаёт минимум в две фотографии, чтобы проверить, что сервис использует значение из репозитория

## Homework 4 — Асинхронная модерация

Старые `POST /predict` и `POST /simple_predict` не меняют бизнес-логику.
Новые обработчики:

- `POST /async_predict` — JSON `{"item_id": 123}`, ответ **202** `{"task_id": 1, "status": "pending"}`; если объявления нет — 404, ошибка валидации — 400.
- `GET /moderation_result/{task_id}` — `{"task_id": 1, "status": "pending|completed|failed", "is_violation": null|bool, "error_message": null|str}`; если задачи нет — 404.

### Как поднять окружение

Откройте **корень репозитория** и активируйте `.venv` (если есть):

```bash
python -m pip install -r requirements.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Внимание: Redpanda и PostgreSQL запускаются в Docker; Python-процессы ниже запускаются **на компьютере**, поэтому Kafka доступна по `localhost:9092`, а PostgreSQL по `localhost:5435`.
Console Redpanda: http://localhost:8080.

Далее в **трёх разных окнах терминала** из корня проекта:

```bash
python -m uvicorn main:app --host 127.0.0.1 --port 8000
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m jobs.moderation_worker
```

Пример запроса:

```bash
curl -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id": 123}'
curl http://127.0.0.1:8000/moderation_result/1
```

`123` должен существовать в таблице `items`. Топики: `moderation.requests` (3 партиции) и `moderation.requests.dlq` (1 партиция). Воркер сохраняет результат той же логикой `PredictionService`, что в прошлом ДЗ.

### Фоновые задачи и мониторинг

После успешных `/predict` и `/simple_predict` FastAPI `BackgroundTasks` дописывает запись в `logs/predictions.jsonl`. **Если приложение аварийно перезапустится сразу после ответа, аудит-запись может потеряться**: задачи работают внутри веб-процесса и не имеют устойчивой очереди. Поэтому основные задачи модерации сохраняем атомарно в PostgreSQL вместе с outbox, а обрабатываем отдельным Kafka-воркером.

Разовый запуск монитора:

```bash
python -m jobs.moderation_monitor
```

Cron-пример в `jobs/crontab.example` (замените абсолютные пути перед установкой в crontab). Каждые 5 минут монитор записывает JSON в `logs/moderation_monitor.log`, при `pending > 10 мин` устанавливает `alert=true`. Недоступность БД фиксируется с `ok=false`; второй одновременный запуск пропускается через `fcntl.flock` (подходит для macOS/Linux).

### Проверка

```bash
python -m pytest tests/ -q
```

Для интеграционных тестов нужна запущенная PostgreSQL с применёнными миграциями. Тесты Kafka используют mocks; при необходимости остановите веб-сервис перед тестами, если он работает с той же тестовой базой. SQL-фикстуры удаляют созданные записи и допускают повторный запуск тестов.
