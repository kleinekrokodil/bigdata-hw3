-- Запрос 3: квантили 0.5 / 0.9 / 0.99 по amount в разрезе стран.
--
-- WHERE amount > 0 — осознанное решение: у view и click amount = 0,
-- и без фильтра медиана по любой стране была бы нулевой, а квантили
-- ничего не говорили бы о распределении денег.
SELECT
    country,
    count()                            AS events,
    quantiles(0.5, 0.9, 0.99)(amount)  AS amount_quantiles
FROM analytics.events
WHERE amount > 0
GROUP BY country
ORDER BY country;
