package events

import (
	"strings"
	"testing"
)

func TestParseValid(t *testing.T) {
	line := "42,1337,purchase,2026-09-14T10:22:31Z,199.99"

	got, err := Parse(line)
	if err != nil {
		t.Fatalf("Parse вернул ошибку: %v", err)
	}

	if got.ID != 42 || got.UserID != 1337 || got.Type != TypePurchase {
		t.Fatalf("поля разобраны неверно: %+v", got)
	}
	if got.Amount != 199.99 {
		t.Fatalf("amount = %v, ожидалось 199.99", got.Amount)
	}
	if got.ProducedAt.UTC().Format(TimeLayout) != "2026-09-14T10:22:31Z" {
		t.Fatalf("produced_at разобран неверно: %v", got.ProducedAt)
	}
}

func TestParseAcceptsCRLF(t *testing.T) {
	if _, err := Parse("1,2,view,2026-09-14T10:22:31Z,0\r"); err != nil {
		t.Fatalf("строка с \\r должна разбираться: %v", err)
	}
}

func TestParseRejectsBrokenLines(t *testing.T) {
	cases := []struct {
		name  string
		line  string
		field string
	}{
		{"пустая строка", "", "line"},
		{"мало полей", "1,2,view", "line"},
		{"лишнее поле", "1,2,view,2026-09-14T10:22:31Z,0,extra", "line"},
		{"event_id не число", "abc,2,view,2026-09-14T10:22:31Z,0", "event_id"},
		{"user_id ноль", "1,0,view,2026-09-14T10:22:31Z,0", "user_id"},
		{"неизвестный тип", "1,2,checkout,2026-09-14T10:22:31Z,0", "type"},
		{"время не RFC3339", "1,2,view,14.09.2026 10:22,0", "produced_at"},
		{"amount не число", "1,2,view,2026-09-14T10:22:31Z,lots", "amount"},
		{"отрицательный amount", "1,2,refund,2026-09-14T10:22:31Z,-5", "amount"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.line)
			if err == nil {
				t.Fatalf("ожидалась ошибка для %q", tc.line)
			}

			var fieldErr *FieldError
			if !asFieldError(err, &fieldErr) {
				t.Fatalf("ожидался *FieldError, получено %T", err)
			}
			if fieldErr.Field != tc.field {
				t.Fatalf("поле ошибки = %q, ожидалось %q", fieldErr.Field, tc.field)
			}
		})
	}
}

func asFieldError(err error, target **FieldError) bool {
	fieldErr, ok := err.(*FieldError)
	if !ok {
		return false
	}
	*target = fieldErr
	return true
}

func TestCSVRoundTrip(t *testing.T) {
	original := "7,99,click,2026-10-01T00:00:00Z,0.00"

	parsed, err := Parse(original)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	if got := parsed.CSV(); got != original {
		t.Fatalf("CSV() = %q, ожидалось %q", got, original)
	}
}

func TestAggregateSumsPairs(t *testing.T) {
	values := []string{"1,10.50", "3,2.25", "1,0.25"}

	got, bad := Aggregate(values)
	if bad != 0 {
		t.Fatalf("битых значений быть не должно, получено %d", bad)
	}
	if got.Count != 5 {
		t.Fatalf("count = %d, ожидалось 5", got.Count)
	}
	if got.Sum != 13.0 {
		t.Fatalf("sum = %v, ожидалось 13", got.Sum)
	}
}

func TestAggregateCountsBrokenValues(t *testing.T) {
	values := []string{"1,10.5", "мусор", "2", "x,1", ""}

	got, bad := Aggregate(values)

	if bad != 3 {
		t.Fatalf("битых значений = %d, ожидалось 3", bad)
	}
	if got.Count != 1 || got.Sum != 10.5 {
		t.Fatalf("корректные значения потеряны: %+v", got)
	}
}

func TestPairStringIsParseable(t *testing.T) {
	pair := Pair{Count: 12, Sum: 345.6}

	back, err := ParsePair(pair.String())
	if err != nil {
		t.Fatalf("Pair.String() не разбирается обратно: %v", err)
	}
	if back.Count != pair.Count || back.Sum != pair.Sum {
		t.Fatalf("round-trip не совпал: %+v != %+v", back, pair)
	}
	if strings.Count(pair.String(), ",") != 1 {
		t.Fatalf("в значении должна быть ровно одна запятая: %q", pair.String())
	}
}
