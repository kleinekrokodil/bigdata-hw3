# HW3. Большие данные и NoSQL

Три независимые части поднимаются одним стеком: HDFS + MapReduce, ClickHouse, Redis.

```powershell
docker compose up -d --build   # первый запуск: образы + данные, 10-15 минут
docker compose ps
```

Артефакты прогонов — в `results/`, скриншоты — в `docs/screenshots/`
(команды для них: `docs/screenshots/HOWTO.md`).

## Часть 1. Hadoop и MapReduce

HDFS: NameNode и три DataNode, `dfs.replication=3`, `dfs.blocksize=32 МБ`.
Задача на Hadoop Streaming (Go): число событий и сумма `amount` по типам,
битые строки - в счётчике `Events.Malformed`.

**1.1. Файл и блоки.** Файл на 210 МБ (4 787 776 строк, 0,1 % намеренно битых)
генерирует и загружает init-сервис `hdfs-init`.

*Гипотеза:* при блоке 32 МБ файл разобьётся на 7 блоков, каждый ляжет на все
три DataNode, `fsck` покажет `Live_repl=3` и `Status: HEALTHY`.

*Результат:* 7 блоков (6 × 33 554 432 Б + 18 874 402 Б), три реплики на трёх
узлах, `Under-replicated: 0`, `Average block replication: 3.0`. Полное чтение
файла из HDFS — 4 787 776 строк за 12 с.

![fsck: блоки и реплики](docs/screenshots/p1-fsck.png)

**1.2. Combiner.** *Гипотеза:* combiner складывает записи внутри map-таска,
поэтому `Map output records` не изменится, а `Reduce input records` упадёт до
числа уникальных ключей на каждый map-таск.

*Результат:* по сети поехало в 136 660 раз меньше записей. 35, а не 5, потому что
combiner выполняется внутри каждого из 7 map-тасков (7 × 5 типов). Итоговые
таблицы обоих прогонов совпадают: `view 2 630 943`, `click 1 195 877`,
`add_to_cart 334 623 / 6 729 092,26`, `purchase 429 555 / 15 808 725,47`,
`refund 192 124 / 7 090 485,04`.

![Счётчики MapReduce с combiner и без](docs/screenshots/p1-counters.png)

**1.3. Отказ DataNode.** *Гипотеза:* при трёх репликах остановка одного узла не
теряет данные: `fsck` покажет недореплицированные блоки, но `Status` останется
`HEALTHY`, чтение и задача продолжат работать, а после возврата узла репликация
восстановится сама.

| Момент | data-nodes | under-replicated | average replication |
|---|---:|---:|---:|
| до остановки | 3 | 0 | 3.0 |
| через 50 с после `stop datanode3` | 2 | 7 (100 %) | 2.0 |
| через 25 с после `start datanode3` | 3 | 0 | 3.0 |

*Результат:* `missing blocks = 0`, `Status: HEALTHY`. При упавшем узле прочитан
весь файл (4 787 776 строк за 12 с) и запущена MapReduce-задача: она отработала
на двух живых репликах и дала ту же таблицу, что и на здоровом кластере -
`Map output records 4 783 122`, `Reduce input records 35`, `Events.Malformed 4 654`,
`view 2 630 943`, `purchase 429 555 / 15 808 725,47` (файлы
`results/part1/mr-datanode3-down-*`). Восстановление мгновенное: узел вернулся со
своими блоками и прислал block report, копировать ничего не пришлось. NameNode
замечает падение за ~36 с благодаря `dfs.namenode.heartbeat.recheck-interval=3000`.

![fsck до и после остановки DataNode](docs/screenshots/p1-datanode-down.png)

## Часть 2. ClickHouse

Образ зафиксирован (`26.11.16.15`, не `latest`), именованный volume, init-скрипты
в `/docker-entrypoint-initdb.d` с префиксами `01_`, `02_`, `03_`.

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id)
```

`LowCardinality` для `event_type` и `country`, `Decimal(12,2)` для денег,
партиционирование по месяцу: данные на 3 месяца, и запрос за месяц не читает
чужие партиции. `ORDER BY` с `event_type` первым ускоряет первый запрос и хуже
всех подходит третьему.

**2.1. Запросы.** Счётчики по типу и часам, топ-10 пользователей по сумме покупок,
квантили 0.5/0.9/0.99 по странам.

*Результат:* в последний час ~3 700 `view`, 1 625 `click`, 584 `purchase`; лидер
по покупкам — `user_id 87 406` с 1 463,36 за 18 покупок; квантили p50 ≈ 24-25,
p90 ≈ 62-66, p99 ≈ 191-213. В третьем запросе стоит `amount > 0`: у `view`/`click`
сумма нулевая, и без фильтра медиана была бы нулём.

![Счётчики событий по типу и часам](docs/screenshots/p2-query-hourly.png)

![Топ-10 пользователей по сумме покупок](docs/screenshots/p2-query-top10.png)

![Квантили по странам](docs/screenshots/p2-query-quantiles.png)

## Часть 3. Redis

AOF (`appendonly yes`, `everysec`), `maxmemory 128 МБ`, политика `allkeys-lru`.
Сценарий — лидерборд на sorted set: `ZINCRBY` начисляет очки, `ZREVRANGE` отдаёт
топ, `ZSCORE` читает позицию. `allkeys-lru` вместо `volatile-*` потому что TTL на
ключи не ставятся, и `volatile`-политики не смогли бы ничего вытеснить.

**3.1. Конфигурация и нагрузка.** *Гипотеза:* вытеснение по LRU не даст памяти
кончиться и не заблокирует запись, а лидерборд на 10 000 игроков поместится в
128 МБ.

*Результат:* 50 000 операций, 64 воркера — 0 ошибок, `p50` 1,0 мс, `p99` 9,4 мс,
35 140 ops/s 

![Конфиг Redis: AOF, память](docs/screenshots/p3-config.png)

![Лидерборд под нагрузкой](docs/screenshots/p3-load.png)

**3.2. Вытеснение.** *Гипотеза:* мусорные ключи доведут `used_memory` до
`maxmemory`, и Redis начнёт вытеснять старые ключи вместо ошибок `OOM`.

*Результат:* `used_memory = 128.00M`, `used_memory_peak = 132.00M`,
`evicted_keys = 101 292`, `dbsize = 98 709`, `aof_last_write_status = ok`. Лидерборд при этом тоже
вытесняется — во время `fill` он холодный, и LRU добирается до него; это цена
`allkeys-lru`, данные возвращаются повторным `run`.

![Вытеснение: evicted_keys и used_memory](docs/screenshots/p3-eviction.png)

