-- Проверка, что сид отработал: должно быть 10 000 000.
SELECT count() AS events FROM analytics.events;
