-- 01_schema.sql — схема витрины событий.
--
-- Файлы в /docker-entrypoint-initdb.d выполняются по алфавиту при ПЕРВОМ
-- старте контейнера (пока каталог /var/lib/clickhouse пуст). Поэтому
-- нумерация 01_, 02_, 03_ задаёт порядок: таблица -> пользователь -> данные.

CREATE DATABASE IF NOT EXISTS analytics;

DROP TABLE IF EXISTS analytics.events;

CREATE TABLE analytics.events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id    UInt64,
    country    LowCardinality(String),
    amount     Decimal(12, 2)
)
ENGINE = MergeTree
-- Партиционирование по месяцу: данные размазаны на 3 месяца, значит будет
-- 3-4 партиции, и запросы с фильтром по дате не читают чужие месяцы.
PARTITION BY toYYYYMM(event_time)
-- Сортировка: сначала тип события, потом время, потом пользователь.
-- Так запрос "счётчики по event_type и часам" читает данные почти
-- последовательно, а внутри одного типа они упорядочены по времени.
ORDER BY (event_type, event_time, user_id);
