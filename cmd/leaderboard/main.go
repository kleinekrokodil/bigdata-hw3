// Command leaderboard — сценарий "лидерборд на sorted set" для части 3.
//
// Инструмент умеет три вещи, и каждая даёт свой скриншот для README:
//
//	run     гоняет нагрузку (ZINCRBY + ZSCORE) и печатает throughput,
//	        перцентили латентности и топ-10 — это скриншот "под нагрузкой";
//	stats   печатает конфиг Redis, память и счётчик evicted_keys;
//	fill    забивает базу мусорными ключами, чтобы вытеснение реально
//	        сработало и его было видно в stats.
//
// Запуск с хоста:      go run ./cmd/leaderboard run -ops 50000 -concurrency 64
// Запуск в compose:    docker compose run --rm loadgen run -ops 50000
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	command := os.Args[1]

	fs := flag.NewFlagSet(command, flag.ExitOnError)
	addr := fs.String("addr", "localhost:6379", "адрес Redis")
	key := fs.String("key", "leaderboard:global", "ключ sorted set лидерборда")
	db := fs.Int("db", 0, "номер базы Redis")

	ops := fs.Int("ops", 50000, "сколько операций сделать в прогоне")
	concurrency := fs.Int("concurrency", 64, "сколько параллельных воркеров")
	players := fs.Int("players", 10000, "сколько различных игроков участвует")
	readRatio := fs.Float64("read-ratio", 0.2, "доля операций чтения (ZSCORE) от 0 до 1")
	topN := fs.Int("top", 10, "сколько строк лидерборда показать")

	fillKeys := fs.Int("keys", 300000, "сколько мусорных ключей создать в fill")
	fillSize := fs.Int("size", 1024, "размер значения в байтах в fill")
	batch := fs.Int("batch", 1000, "размер пайплайна в fill")

	if err := fs.Parse(os.Args[2:]); err != nil {
		os.Exit(2)
	}

	ctx := context.Background()
	client := redis.NewClient(&redis.Options{
		Addr:     *addr,
		DB:       *db,
		PoolSize: *concurrency + 8,
	})
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		fmt.Fprintf(os.Stderr, "не удалось подключиться к Redis по %s: %v\n", *addr, err)
		fmt.Fprintln(os.Stderr, "подсказка: docker compose ps — контейнер redis должен быть healthy")
		os.Exit(1)
	}

	var err error
	switch command {
	case "run":
		err = runLoad(ctx, client, *key, *ops, *concurrency, *players, *readRatio, *topN)
	case "top":
		err = printTop(ctx, client, *key, *topN)
	case "stats":
		err = printStats(ctx, client, *key)
	case "fill":
		err = fill(ctx, client, *fillKeys, *fillSize, *batch)
	case "reset":
		err = reset(ctx, client, *key)
	default:
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `leaderboard <команда> [флаги]

команды:
  run     нагрузочный прогон: throughput, перцентили латентности, топ-10
  top     только топ игроков (ZREVRANGE)
  stats   конфиг Redis, память, AOF, evicted_keys
  fill    забить базу ключами и вызвать вытеснение
  reset   удалить ключ лидерборда

пример:
  go run ./cmd/leaderboard run -ops 50000 -concurrency 64 -players 10000
`)
}

func runLoad(ctx context.Context, client *redis.Client, key string, ops, concurrency, players int, readRatio float64, topN int) error {
	if ops <= 0 || concurrency <= 0 || players <= 0 {
		return errors.New("ops, concurrency и players должны быть положительными")
	}
	if concurrency > ops {
		concurrency = ops
	}

	perWorker := ops / concurrency
	opsPerWorker := make([]int, concurrency)
	for i := range opsPerWorker {
		opsPerWorker[i] = perWorker
	}
	rest := ops - perWorker*concurrency
	for i := 0; i < rest; i++ {
		opsPerWorker[i]++
	}

	fmt.Printf("=== Часть 3. Redis: лидерборд (ZADD/ZINCRBY + ZREVRANGE) ===\n")
	fmt.Printf("ключ %s, игроков %s, операций %s, воркеров %d, чтений %.0f%%\n\n",
		key, thousands(int64(players)), thousands(int64(ops)), concurrency, readRatio*100)

	start := time.Now()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		latency  []time.Duration
		failures int64
		misses   int64
	)

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID, count int) {
			defer wg.Done()

			local := make([]time.Duration, 0, count)
			var failed, missed int64
			// Свой генератор на воркер: общий math/rand.Rand под мьютексом
			// стал бы узким местом и испортил замеры.
			rnd := newRNG(uint64(workerID)*7919 + uint64(time.Now().UnixNano()))

			for i := 0; i < count; i++ {
				// Игрока и тип операции выбираем РАЗНЫМИ числами. Если брать их
				// из одного, то при players, кратном 1000, операция оказывается
				// функцией от номера игрока (dice%1000 = (dice%players)%1000),
				// и часть игроков вообще никогда не попадает в запись.
				playerDice := rnd.next()
				opDice := rnd.next()
				player := "player:" + strconv.Itoa(int(playerDice%uint64(players))+1)

				opStart := time.Now()
				var err error
				if opDice%1000 < uint64(readRatio*1000) {
					_, err = client.ZScore(ctx, key, player).Result()
					if errors.Is(err, redis.Nil) {
						// Игрока ещё нет в лидерборде: это промах кэша,
						// а не ошибка Redis.
						missed++
						err = nil
					}
				} else {
					score := float64(rnd.next()%100) + 1
					_, err = client.ZIncrBy(ctx, key, score, player).Result()
				}
				local = append(local, time.Since(opStart))

				if err != nil {
					failed++
				}
			}

			mu.Lock()
			latency = append(latency, local...)
			failures += failed
			misses += missed
			mu.Unlock()
		}(w, opsPerWorker[w])
	}

	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })

	total := len(latency)
	succeeded := total - int(failures)
	throughput := float64(succeeded) / elapsed.Seconds()

	fmt.Printf("продолжительность     : %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("пропускная способность: %s ops/s\n", thousands(int64(throughput)))
	fmt.Printf("успешных операций     : %s из %s\n", thousands(int64(succeeded)), thousands(int64(total)))
	fmt.Printf("ошибок                : %s (%.2f%%)\n", thousands(failures), 100*float64(failures)/float64(total))
	fmt.Printf("промахов ZSCORE       : %s (игрока ещё нет в лидерборде — это не ошибка)\n", thousands(misses))
	fmt.Println()
	fmt.Println("латентность на операцию:")
	fmt.Printf("  p50 %s | p90 %s | p95 %s | p99 %s | max %s\n",
		percentile(latency, 0.50), percentile(latency, 0.90), percentile(latency, 0.95),
		percentile(latency, 0.99), latency[total-1])
	fmt.Println()

	card, err := client.ZCard(ctx, key).Result()
	if err != nil {
		return err
	}
	fmt.Printf("в лидерборде %s игроков (ZCARD %s)\n\n", thousands(card), key)

	return printTop(ctx, client, key, topN)
}

func printTop(ctx context.Context, client *redis.Client, key string, topN int) error {
	entries, err := client.ZRevRangeWithScores(ctx, key, 0, int64(topN-1)).Result()
	if err != nil {
		return err
	}

	fmt.Printf("топ-%d игроков (ZREVRANGE %s 0 %d WITHSCORES):\n", topN, key, topN-1)
	fmt.Println("  место  игрок            очки")

	for i, entry := range entries {
		member, ok := entry.Member.(string)
		if !ok {
			member = fmt.Sprint(entry.Member)
		}
		fmt.Printf("  %5d  %-16s %10.0f\n", i+1, member, entry.Score)
	}
	fmt.Println()

	return nil
}

func printStats(ctx context.Context, client *redis.Client, key string) error {
	fmt.Printf("=== Часть 3. Redis: конфигурация и память ===\n\n")

	configKeys := []string{"maxmemory", "maxmemory-policy", "appendonly", "appendfsync"}
	fmt.Println("конфиг:")
	for _, name := range configKeys {
		values, err := client.ConfigGet(ctx, name).Result()
		if err != nil {
			return err
		}
		fmt.Printf("  %-18s = %s\n", name, values[name])
	}

	fmt.Println()
	fmt.Println("память и вытеснение:")
	info, err := client.Info(ctx, "memory", "stats", "persistence").Result()
	if err != nil {
		return err
	}
	parsed := parseInfo(info)

	printInfoLine(parsed, "used_memory_human", "  %-22s = %s\n")
	printInfoLine(parsed, "used_memory_peak_human", "  %-22s = %s\n")
	printInfoLine(parsed, "maxmemory_human", "  %-22s = %s\n")
	printInfoLine(parsed, "mem_fragmentation_ratio", "  %-22s = %s\n")
	printInfoLine(parsed, "evicted_keys", "  %-22s = %s\n")
	printInfoLine(parsed, "expired_keys", "  %-22s = %s\n")
	printInfoLine(parsed, "keyspace_hits", "  %-22s = %s\n")
	printInfoLine(parsed, "keyspace_misses", "  %-22s = %s\n")
	printInfoLine(parsed, "aof_enabled", "  %-22s = %s\n")
	printInfoLine(parsed, "aof_last_write_status", "  %-22s = %s\n")

	dbSize, err := client.DBSize(ctx).Result()
	if err != nil {
		return err
	}
	card, err := client.ZCard(ctx, key).Result()
	if err != nil {
		// Ключа может не быть — это не ошибка для команды stats.
		card = 0
	}
	fmt.Printf("  %-22s = %d\n", "dbsize", dbSize)
	fmt.Printf("  %-22s = %d\n", "zcard("+key+")", card)

	return nil
}

func fill(ctx context.Context, client *redis.Client, keys, size, batch int) error {
	if keys <= 0 || size <= 0 || batch <= 0 {
		return errors.New("keys, size и batch должны быть положительными")
	}

	payload := strings.Repeat("x", size)
	fmt.Printf("=== Часть 3. Redis: заполняем память, чтобы сработало вытеснение ===\n")
	fmt.Printf("ключей %s по %d байт (примерно %.0f МБ данных)\n\n",
		thousands(int64(keys)), size, float64(keys*size)/(1024*1024))

	start := time.Now()
	written := 0

	for written < keys {
		pipe := client.Pipeline()
		limit := written + batch
		if limit > keys {
			limit = keys
		}
		for ; written < limit; written++ {
			pipe.Set(ctx, fmt.Sprintf("filler:%d", written), payload, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("пайплайн на ключе %d: %w", written, err)
		}
		if written%(batch*10) == 0 {
			fmt.Printf("  записано %s ключей (%s)\n", thousands(int64(written)), time.Since(start).Round(time.Millisecond))
		}
	}

	fmt.Printf("\nготово за %s, записано %s ключей\n\n", time.Since(start).Round(time.Millisecond), thousands(int64(written)))

	return printStats(ctx, client, "leaderboard:global")
}

func reset(ctx context.Context, client *redis.Client, key string) error {
	deleted := int64(0)

	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, "filler:*", 1000).Result()
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			n, err := client.Del(ctx, keys...).Result()
			if err != nil {
				return err
			}
			deleted += n
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}

	if n, err := client.Del(ctx, key).Result(); err != nil {
		return err
	} else {
		deleted += n
	}

	fmt.Printf("удалено ключей: %s\n", thousands(deleted))

	return nil
}

// newRNG — маленький xorshift, чтобы не тащить math/rand.Rand с мьютексом
// в горячий цикл и не портить замеры латентности.
func newRNG(seed uint64) *xorshift {
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	return &xorshift{state: seed}
}

type xorshift struct{ state uint64 }

func (x *xorshift) next() uint64 {
	x.state ^= x.state << 13
	x.state ^= x.state >> 7
	x.state ^= x.state << 17
	return x.state
}

// percentile ждёт уже отсортированный по возрастанию срез.
func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(q * float64(len(sorted)-1))
	return sorted[index]
}

// thousands печатает целое с пробелами между разрядами: 1 250 000.
func thousands(value int64) string {
	sign := ""
	if value < 0 {
		sign = "-"
		value = -value
	}

	digits := strconv.FormatInt(value, 10)
	var out []byte
	for i, d := range []byte(digits) {
		if i > 0 && (len(digits)-i)%3 == 0 {
			out = append(out, ' ')
		}
		out = append(out, d)
	}

	return sign + string(out)
}

func parseInfo(raw string) map[string]string {
	out := make(map[string]string)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		out[name] = value
	}
	return out
}

func printInfoLine(info map[string]string, name, format string) {
	value, ok := info[name]
	if !ok {
		value = "n/a"
	}
	fmt.Printf(format, name, value)
}
