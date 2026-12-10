-- Запрос 1: число событий по event_type и toStartOfHour(event_time).
-- Смотрим последние часы: 40 строк — это 8 часов по 5 типов событий,
-- столько помещается на скриншот.
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM analytics.events
GROUP BY hour, event_type
ORDER BY hour DESC, events DESC
LIMIT 40;
