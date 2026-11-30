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
