// Command genfile генерирует CSV-файл с событиями для загрузки в HDFS.
//
// Файл намеренно содержит небольшую долю битых строк: без них счётчик
// MapReduce "Events.Malformed" был бы нулевым и показывать его в отчёте
// было бы неинтересно.
package main

import (
	"bufio"
	"flag"
	"log"
	"math"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/kleinekrokodil/bigdata-hw3/internal/events"
)

// corruptions описывает способы испортить строку.
var corruptions = []func(fields []string) []string{
	// 1. потеряли поле amount
	func(f []string) []string { return f[:4] },
	// 2. amount не число
	func(f []string) []string { f[4] = "n/a"; return f },
	// 3. неизвестный тип события
	func(f []string) []string { f[2] = "checkout"; return f },
	// 4. сломанная дата
	func(f []string) []string { f[3] = "14.09.2026 10:22"; return f },
	// 5. event_id отрицательный
	func(f []string) []string { f[0] = "-" + f[0]; return f },
}

func main() {
	out := flag.String("out", "/tmp/events.csv", "куда писать CSV")
	targetMB := flag.Int("target-mb", 210, "целевой размер файла в мегабайтах (по 1024*1024)")
	badRate := flag.Float64("bad-rate", 0.001, "доля битых строк, например 0.001 = 0.1%")
	seed := flag.Int64("seed", 42, "seed генератора: одинаковый seed даёт одинаковый файл")
	users := flag.Int("users", 100000, "число различных user_id")
	days := flag.Int("days", 90, "на сколько дней назад размазать produced_at")
	flag.Parse()

	if *badRate < 0 || *badRate > 0.5 {
		log.Fatalf("bad-rate должен быть в диапазоне 0..0.5, получено %v", *badRate)
	}

	file, err := os.Create(*out)
	if err != nil {
		log.Fatalf("не удалось создать %s: %v", *out, err)
	}
	defer file.Close()

	writer := bufio.NewWriterSize(file, 1<<20)
	defer writer.Flush()

	rnd := rand.New(rand.NewSource(*seed))
	targetBytes := int64(*targetMB) * 1024 * 1024
	window := time.Duration(*days) * 24 * time.Hour
	now := time.Now().UTC().Truncate(time.Second)

	weights := make([]float64, len(events.Weights))
	var totalWeight float64
	for i, w := range events.Weights {
		weights[i] = w.Weight
		totalWeight += w.Weight
	}

	var written int64
	var lines, corrupted int64
	eventID := int64(0)

	for written < targetBytes {
		eventID++

		typ := pickType(rnd, weights, totalWeight)
		amount := amountFor(rnd, typ)
		producedAt := now.Add(-time.Duration(rnd.Int63n(int64(window))))

		event := events.Event{
			ID:         eventID,
			UserID:     uint64(rnd.Intn(*users) + 1),
			Type:       typ,
			ProducedAt: producedAt,
			Amount:     amount,
		}

		fields := []string{
			strconv.FormatInt(event.ID, 10),
			strconv.FormatUint(event.UserID, 10),
			event.Type,
			event.ProducedAt.Format(events.TimeLayout),
			strconv.FormatFloat(event.Amount, 'f', 2, 64),
		}

		if rnd.Float64() < *badRate {
			fields = corruptions[rnd.Intn(len(corruptions))](fields)
			corrupted++
		}

		line := joinCSV(fields)
		n, err := writer.WriteString(line + "\n")
		if err != nil {
			log.Fatalf("ошибка записи: %v", err)
		}
		written += int64(n)
		lines++

		if lines%1_000_000 == 0 {
			log.Printf("сгенерировано %d строк (%.0f МБ)", lines, float64(written)/(1024*1024))
		}
	}

	if err := writer.Flush(); err != nil {
		log.Fatalf("ошибка flush: %v", err)
	}

	log.Printf("готово: %s, %d строк, %.1f МБ, битых %d (%.3f%%)",
		*out, lines, float64(written)/(1024*1024), corrupted, 100*float64(corrupted)/float64(lines))
}

func joinCSV(fields []string) string {
	out := ""
	for i, f := range fields {
		if i > 0 {
			out += ","
		}
		out += f
	}
	return out
}

func pickType(rnd *rand.Rand, weights []float64, total float64) string {
	r := rnd.Float64() * total
	for i, w := range weights {
		if r < w {
			return events.Weights[i].Type
		}
		r -= w
	}
	return events.Weights[len(events.Weights)-1].Type
}

// amountFor даёт нулевую сумму для просмотров и кликов и логнормальное
// распределение (медиана около 20, длинный хвост до тысяч) для покупок.
func amountFor(rnd *rand.Rand, typ string) float64 {
	switch typ {
	case events.TypeView, events.TypeClick:
		return 0
	case events.TypeAddToCart:
		return math.Round(10+rnd.Float64()*40*100) / 100
	default:
		return math.Round(math.Exp(3.0+1.1*rnd.NormFloat64())*100) / 100
	}
}
