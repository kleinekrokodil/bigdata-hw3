// Package events содержит общий для генератора, MapReduce-задачи и ClickHouse
// набор правил: какие бывают типы событий, как выглядит строка CSV и как
// агрегировать счётчики в reducer/combiner.
package events

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Типы событий. Порядок и веса должны совпадать с 03_seed.sql в ClickHouse:
// так часть 1 и часть 2 описывают один и тот же поток данных.
const (
	TypeView      = "view"
	TypeClick     = "click"
	TypeAddToCart = "add_to_cart"
	TypePurchase  = "purchase"
	TypeRefund    = "refund"
)

// ValidTypes перечисляет допустимые значения поля type.
var ValidTypes = []string{TypeView, TypeClick, TypeAddToCart, TypePurchase, TypeRefund}

var validTypes = map[string]bool{
	TypeView:      true,
	TypeClick:     true,
	TypeAddToCart: true,
	TypePurchase:  true,
	TypeRefund:    true,
}

// Weights — вероятности типов событий. Воронка: много просмотров,
// мало покупок, ещё меньше возвратов. Те же веса заданы в 03_seed.sql.
var Weights = []struct {
	Type   string
	Weight float64
}{
	{TypeView, 0.55},
	{TypeClick, 0.25},
	{TypeAddToCart, 0.07},
	{TypePurchase, 0.09},
	{TypeRefund, 0.04},
}

// Columns — поля входного CSV в порядке следования.
var Columns = []string{"event_id", "user_id", "type", "produced_at", "amount"}

// TimeLayout — формат produced_at (RFC 3339, например 2026-09-14T10:22:31Z).
const TimeLayout = time.RFC3339

// Event — одна строка входного файла.
type Event struct {
	ID         int64
	UserID     uint64
	Type       string
	ProducedAt time.Time
	Amount     float64
}

// FieldError описывает, почему строка не разобралась: какие данные
// испорчены. Такие строки не валят задачу, а считаются в-counter.
type FieldError struct {
	Field  string
	Reason string
}

func (e *FieldError) Error() string {
	return fmt.Sprintf("%s: %s", e.Field, e.Reason)
}

// Parse разбирает строку CSV без заголовка:
// event_id,user_id,type,produced_at,amount
func Parse(line string) (Event, error) {
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return Event{}, &FieldError{"line", "пустая строка"}
	}

	fields := strings.Split(line, ",")
	if len(fields) != len(Columns) {
		return Event{}, &FieldError{
			Field:  "line",
			Reason: fmt.Sprintf("ожидалось %d полей, получено %d", len(Columns), len(fields)),
		}
	}

	id, err := strconv.ParseInt(strings.TrimSpace(fields[0]), 10, 64)
	if err != nil || id <= 0 {
		return Event{}, &FieldError{"event_id", fmt.Sprintf("%q не положительное целое", fields[0])}
	}

	userID, err := strconv.ParseUint(strings.TrimSpace(fields[1]), 10, 64)
	if err != nil || userID == 0 {
		return Event{}, &FieldError{"user_id", fmt.Sprintf("%q не положительное целое", fields[1])}
	}

	typ := strings.TrimSpace(fields[2])
	if !validTypes[typ] {
		return Event{}, &FieldError{"type", fmt.Sprintf("неизвестный тип %q", typ)}
	}

	producedAt, err := time.Parse(TimeLayout, strings.TrimSpace(fields[3]))
	if err != nil {
		return Event{}, &FieldError{"produced_at", fmt.Sprintf("%q не в формате RFC3339", fields[3])}
	}

	amount, err := strconv.ParseFloat(strings.TrimSpace(fields[4]), 64)
	if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 0 {
		return Event{}, &FieldError{"amount", fmt.Sprintf("%q не неотрицательное число", fields[4])}
	}

	return Event{
		ID:         id,
		UserID:     userID,
		Type:       typ,
		ProducedAt: producedAt,
		Amount:     amount,
	}, nil
}

// CSV собирает строку обратно — ровно в том виде, в котором её ждёт Parse.
func (e Event) CSV() string {
	return fmt.Sprintf("%d,%d,%s,%s,%.2f", e.ID, e.UserID, e.Type, e.ProducedAt.UTC().Format(TimeLayout), e.Amount)
}

// Pair — пара (количество событий, сумма amount), которую mapper испускает
// для одного события, а combiner/reducer складывают между собой.
type Pair struct {
	Count int64
	Sum   float64
}

// String печатает пару в формате "count,sum" — это второй столбец внутри
// значения MapReduce, поэтому reducer и combiner понимают друг друга.
func (p Pair) String() string {
	return fmt.Sprintf("%d,%.2f", p.Count, p.Sum)
}

// Add прибавляет другую пару.
func (p *Pair) Add(other Pair) {
	p.Count += other.Count
	p.Sum += other.Sum
}

// ParsePair разбирает значение "count,sum", которое произвёл mapper или combiner.
func ParsePair(value string) (Pair, error) {
	countPart, sumPart, ok := strings.Cut(value, ",")
	if !ok {
		return Pair{}, fmt.Errorf("значение %q не в формате count,sum", value)
	}

	count, err := strconv.ParseInt(strings.TrimSpace(countPart), 10, 64)
	if err != nil || count < 0 {
		return Pair{}, fmt.Errorf("счётчик %q не неотрицательное целое", countPart)
	}

	sum, err := strconv.ParseFloat(strings.TrimSpace(sumPart), 64)
	if err != nil || math.IsNaN(sum) || math.IsInf(sum, 0) {
		return Pair{}, fmt.Errorf("сумма %q не число", sumPart)
	}

	return Pair{Count: count, Sum: sum}, nil
}

// Aggregate складывает все значения одного ключа и возвращает итог вместе
// с числом испорченных значений (они уходят в тот же счётчик, что и битые строки).
func Aggregate(values []string) (Pair, int) {
	total := Pair{}
	bad := 0

	for _, value := range values {
		if value == "" {
			continue
		}
		pair, err := ParsePair(value)
		if err != nil {
			bad++
			continue
		}
		total.Add(pair)
	}

	return total, bad
}
