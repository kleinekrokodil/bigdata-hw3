-- 02_users.sql — read-only пользователь для аналитика.
--
-- В ClickHouse пользователь, профиль настроек и квота — это объекты SQL
-- (а не только XML), поэтому всё описано здесь. Требует, чтобы у
-- пользователя default было включено управление доступом: в compose это
-- делает CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1.

-- sha256_password: сервер хранит не сам пароль, а его sha256-хеш
-- (см. system.users -> auth_type = 'sha256_password').
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_password BY 'analyst_ro_pass_2026';

-- Профиль ограничивает аналитика: только чтение, 2 ГБ памяти, 30 секунд
-- на запрос. readonly = 1 запрещает любые изменения данных и схемы.
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
    SETTINGS readonly = 1,
             max_memory_usage = 2000000000,
             max_execution_time = 30
    TO analyst_ro;

-- Без явного GRANT пользователь не увидит ничего, кроме своих таблиц.
GRANT SELECT ON analytics.events TO analyst_ro;

-- Квота: не больше 100 запросов в час. Считаются все запросы, включая
-- неудачные, поэтому квота реально ограничивает нагрузку на кластер.
CREATE QUOTA IF NOT EXISTS analyst_ro_hourly
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
