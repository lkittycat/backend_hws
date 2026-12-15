# Модерация объявлений

FastAPI + PostgreSQL 16. Нужен Python 3.10+.

## Запуск

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev
```

Документация API: http://127.0.0.1:8000/docs.

База по умолчанию: `postgresql://postgres:postgres@localhost:5435/hw`.
Другое подключение задаётся через `DATABASE_URL`, для мигратора — через `-c`.
Настройки мигратора лежат в `db/migrations.yml`.

Если при установке на Mac возникает `library 'ssl' not found`:

```sh
ARCHFLAGS="-arch $(uname -m)" LDFLAGS="-L$(brew --prefix openssl@3)/lib" \
  pip install -r requirements-dev.txt
```

## Ручки

- `GET /` — проверка работы сервиса.
- `POST /predict` — предсказание по данным объявления и продавца.
- `POST /simple_predict` — предсказание по `item_id`.

```sh
curl -X POST http://127.0.0.1:8000/simple_predict \
  -H 'Content-Type: application/json' \
  -d '{"item_id": 1}'
```

Ответ: `true`, если продавец не подтверждён и у объявления нет фотографий,
иначе `false`. Некорректный запрос возвращает 400, отсутствующее объявление —
404, внутренняя ошибка — 500.

В БД две таблицы: `users` и `items`. Поле `items.seller_id` ссылается на
`users.id`. Записи создаются через `UserRepository.create` и
`ItemRepository.create`. Для `/simple_predict` данные получаются одним `JOIN`.

## Тесты

```sh
python -m pytest -q
```

С проверкой PostgreSQL:

```sh
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw python -m pytest -q
```

Без `TEST_DATABASE_URL` тесты с БД пропускаются. Тестовые данные создаются
фикстурами и откатываются после каждого теста.

## Асинхронная модерация

После запуска зависимостей и миграций создайте топики и запустите процессы
в отдельных терминалах из каталога проекта:

```sh
./docker/redpanda/create_topics.sh
fastapi dev
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Адрес Kafka по умолчанию — `localhost:9092`; его можно изменить через
`KAFKA_BOOTSTRAP_SERVERS`. Консоль Redpanda: http://localhost:8080.
`POST /async_predict` принимает `{"item_id": 1}` и возвращает идентификатор
задачи; её статус и результат доступны через `GET /moderation_result/{task_id}`.
Relay может отправить событие повторно после сбоя, поэтому воркер сохраняет
идентификатор обработанного события вместе с результатом в транзакции.

Для мониторинга создайте каталог `logs`, исправьте абсолютные пути в
`jobs/crontab.example` и добавьте строку в crontab. Скрипт каждые пять минут
дописывает метрики в `logs/moderation_monitor.log`.

Аудит-запись в `logs/predictions.jsonl` может потеряться при перезапуске сразу
после ответа: BackgroundTasks выполняется в процессе приложения и не сохраняется
в очереди. Для задач модерации используется транзакционный outbox, чтобы задача
не терялась при остановке приложения или недоступности Kafka.

## Redis и закрытие объявлений

Redis запускается вместе с остальными сервисами. При запуске Python-процессов
на хосте используется `redis://localhost:6379/0`; адрес можно задать через
`REDIS_URL`. После обновления выполните `pgmigrate -d db -t latest migrate`.
`GET /moderation_result/{task_id}` сохраняет завершённый результат в Redis на
час; ожидающие и неуспешные задачи читаются из PostgreSQL. Если Redis недоступен,
операции с кэшем возвращают ошибку: это предотвращает выдачу устаревших данных
после закрытия объявления.

`POST /close` с телом `{"item_id": 1}` закрывает объявление и удаляет все его
сохранённые результаты, включая записи в кэше. Закрытое объявление нельзя снова
передать на модерацию. Обработка модели имитируется задержкой от 100 мс до 6 с;
для сохранённого результата повторное чтение выполняется из кэша.

Тесты разделены по маркеру:

```sh
python -m pytest -m 'not integration'
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw \
TEST_REDIS_URL=redis://localhost:6379/1 python -m pytest -m integration
```
