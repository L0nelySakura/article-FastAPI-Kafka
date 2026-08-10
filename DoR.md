# DoR

## Шаги реализации

1. Скелет репо: структура `publisher/` + `indexer/`, `docker-compose.yml` с брокером
   (Redpanda — Kafka-совместимый, поднимается без ZooKeeper), `.env.example`,
   `requirements.txt` для обоих сервисов (30м)
2. Pydantic-модели статьи и события `article.published` (`article_id`, `version`,
   `title`, `body`, `author`) + `pydantic-settings` конфиг для обоих сервисов
   (broker url, топики) (30м)
3. `publisher`: хранилище (SQLite через `aiosqlite`, версионирование под
   `asyncio.Lock`), `POST /articles/`, `PUT /articles/{id}` с инкрементом
   `version`, `GET /articles/{id}` (1-1.5ч)
4. `publisher`: `aiokafka` producer + **transactional outbox** — статья
   и событие пишутся одной транзакцией, фоновый релей досылает события
   в Kafka с `key=article_id` (партиционирование по статье) (1.5-2ч)
5. `indexer`: фоновый `aiokafka` consumer в FastAPI lifespan (старт с приложением,
   graceful shutdown, manual commit) (45м)
6. `indexer`: идемпотентная индексация — отбрасываем дубль/более старую версию
   по `article_id`+`version`; инвертированный индекс `token -> article_id`
   с числом вхождений в SQLite (1-1.5ч)
7. `indexer`: `GET /search` (сортировка по числу вхождений), `GET /health`
   с реальным статусом консьюмера (30-45м)
8. At-least-once + DLQ: коммит оффсета только после успешной индексации;
   ограниченный ретрай на "отравленном" сообщении, затем — в
   `article.published.dlq`, идём дальше (1-1.5ч)
9. `docker compose up` — сквозная проверка, дебаг таймингов между брокером
   и сервисами (30-45м)
10. README (запуск, сценарий publish→search, обоснование выбора Kafka-клиента,
    раздел "Компромиссы и что бы сделал с большим временем") (30-45м)

### Бонусы (по остатку времени, в этом порядке)

11. `pytest`: 82 юнит-теста (хранилище и атомарность outbox, релей,
    индекс, консьюмер, HTTP-контракты обоих сервисов) + 18 интеграционных
    поверх поднятого контура (publish→search, переиндексация на PUT,
    идемпотентность, путь в DLQ, вычерпывание outbox) (1-1.5ч)
12. Consumer group на 2 инстанса `indexer` (`--scale indexer=2`) (15-20м)
13. Исходящее событие `article.indexed` после успешной индексации (30-45м)
14. `SKIP_KAFKA` — режим без брокера, события in-process, для локальной
    разработки (30-45м)
15. `/metrics` или структурные логи: processed/dlq counters, консьюмер-лаг (30-45м)

## Шаги валидации

1. `docker compose up -d` → `docker compose ps` показывает все сервисы healthy
2. `POST /articles/` → `201` + `article_id`; через ≤2-3с `GET /search?q=<слово
   из title>` на indexer находит статью
3. `docker compose stop redpanda` → `POST /articles/` всё равно отвечает `201`,
   `GET /health` у publisher показывает растущий `outbox.pending`; после
   `docker compose start redpanda` события уезжают сами и статья находится
   поиском без рестарта publisher'а
4. `PUT /articles/{article_id}` с новым `title` → по старому слову статья не
   находится, по новому — находится; в индексе одна запись на `article_id`
   (не две)
5. Две статьи с разным числом вхождений одного слова → в `GET /search` первой
   идёт та, где слово встречается чаще
6. Одно и то же сообщение (тот же `article_id`+`version`) публикуется в топик
   дважды подряд → в индексе ровно одна запись, в `GET /health` растёт
   `consumed` и `skipped`, но не `indexed`
7. В топик публикуется заведомо битый JSON → `GET /health` у `indexer`
   остаётся `200`, сообщение оказывается в `article.published.dlq`
   (проверка отдельным консьюмером/`rpk topic consume`), следующее валидное
   сообщение всё равно индексируется
8. `docker compose kill indexer` в процессе обработки пачки, затем
   `docker compose up indexer` → незакоммиченные события переобрабатываются,
   ничего не потеряно
9. `docker compose up --scale indexer=2` (если сделан бонус 12) → оба
   инстанса в одной consumer group, `GET /search` на любом видит всё
   опубликованное
10. `pytest tests/unit` без поднятого Docker → зелено; `docker compose
    --profile test run --rm tests` при поднятом контуре → зелено. Обычный
    `docker compose up` сервис `tests` не поднимает
