# DoR

## Шаги реализации

1. Скелет репо: структура `publisher/` + `indexer/`, `docker-compose.yml` с брокером
   (Redpanda — Kafka-совместимый, поднимается без ZooKeeper), `.env.example`,
   `requirements.txt` для обоих сервисов (30м)
2. Pydantic-модели статьи и события `article.published` (`article_id`, `version`,
   `title`, `body`, `author`) + `pydantic-settings` конфиг для обоих сервисов
   (broker url, топики) (30м)
3. `publisher`: хранилище (in-memory, версионирование под `asyncio.Lock`),
   `POST /articles/`, `PUT /articles/{id}` с инкрементом `version`,
   `GET /articles/{id}` (1-1.5ч)
4. `publisher`: `aiokafka` producer, `publish article.published` с `key=article_id`
   (партиционирование по статье), `await` ack от брокера перед `201` (45м-1ч)
5. `indexer`: фоновый `aiokafka` consumer в FastAPI lifespan (старт с приложением,
   graceful shutdown, manual commit) (45м)
6. `indexer`: идемпотентная индексация — отбрасываем дубль/более старую версию
   по `article_id`+`version`; простой инвертированный индекс в памяти (1-1.5ч)
7. `indexer`: `GET /search` (сортировка по числу вхождений), `GET /health`
   с реальным статусом консьюмера (30-45м)
8. At-least-once + DLQ: коммит оффсета только после успешной индексации;
   ограниченный ретрай на "отравленном" сообщении, затем — в
   `article.published.dlq`, идём дальше (1-1.5ч)
9. `docker compose up` — сквозная проверка, дебаг таймингов между брокером
   и сервисами (30-45м)
10. README (запуск, сценарий publish→search, обоснование выбора Kafka-клиента,
    раздел "Компромиссы и что бы сделал с бо́льшим временем") (30-45м)

### Бонусы (по остатку времени, в этом порядке)

11. `SKIP_KAFKA` — режим без брокера, события in-process, для локальной
    разработки (30-45м)
12. Consumer group на 2 инстанса `indexer` (`--scale indexer=2`) (15-20м)
13. Исходящее событие `article.indexed` после успешной индексации (30-45м)
14. `pytest`: идемпотентность (дубль события → одна запись в индексе) и путь
    в DLQ (битый JSON → DLQ, здоровый consumer продолжает работать) (1-1.5ч)
15. `/metrics` или структурные логи: processed/dlq counters, консьюмер-лаг (30-45м)

## Шаги валидации

1. `docker compose up -d` → `docker compose ps` показывает все сервисы healthy
2. `POST /articles/` → `201` + `article_id`; через ≤2-3с `GET /search?q=<слово
   из title>` на indexer находит статью
3. `PUT /articles/{article_id}` с новым `title` → по старому слову статья не
   находится, по новому — находится; в индексе одна запись на `article_id`
   (не две)
4. Одно и то же сообщение (тот же `article_id`+`version`) публикуется в топик
   дважды подряд → в индексе ровно одна запись, `processed`-счётчик не
   удваивается
5. В топик публикуется заведомо битый JSON → `GET /health` у `indexer`
   остаётся `200`, сообщение оказывается в `article.published.dlq`
   (проверка отдельным консьюмером/`rpk topic consume`), следующее валидное
   сообщение всё равно индексируется
6. `docker compose kill indexer` в процессе обработки пачки, затем
   `docker compose up indexer` → незакоммиченные события переобрабатываются,
   ничего не потеряно
7. `docker compose up --scale indexer=2` (если сделан бонус 12) → оба
   инстанса в одной consumer group, `GET /search` на любом видит всё
   опубликованное

