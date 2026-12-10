// Command eventsjob — одна программа для всех трёх ролей Hadoop Streaming.
//
//	mapper    читает CSV-строки, печатает "тип<TAB>1,amount", битые строки
//	          отправляет в счётчик Events.Malformed;
//	combiner  складывает значения одного типа и печатает результат в формате
//	          mapper-а, чтобы reducer не заметил разницы;
//	reducer   складывает значения одного типа и печатает итоговую таблицу
//	          "тип<TAB>количество<TAB>сумма".
//
// Формат значения "количество,сумма" выбран не случайно: Hadoop Streaming
// склеивает все значения одного ключа через TAB в одну строку, поэтому
// внутри значения не должно быть TAB-ов — запятая безопасна.
package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/kleinekrokodil/bigdata-hw3/internal/events"
)

const (
	counterGroup = "Events"
	malformed    = "Malformed"
	badValues    = "MalformedValues"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "usage: eventsjob <mapper|combiner|reducer>\n")
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "mapper":
		err = runMapper(os.Stdin, os.Stdout, os.Stderr)
	case "combiner":
		err = runAggregate(os.Stdin, os.Stdout, os.Stderr, false)
	case "reducer":
		err = runAggregate(os.Stdin, os.Stdout, os.Stderr, true)
	default:
		fmt.Fprintf(os.Stderr, "неизвестная роль %q\n", os.Args[1])
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "eventsjob: %v\n", err)
		os.Exit(1)
	}
}

// runMapper превращает каждую строку входа в пару "тип -> 1,amount".
func runMapper(in io.Reader, out, errOut io.Writer) error {
	scanner := newScanner(in)

	writer := bufio.NewWriterSize(out, 1<<16)
	defer writer.Flush()

	var malformedCount int64

	for scanner.Scan() {
		event, err := events.Parse(scanner.Text())
		if err != nil {
			malformedCount++
			continue
		}

		value := events.Pair{Count: 1, Sum: event.Amount}
		if _, err := fmt.Fprintf(writer, "%s\t%s\n", event.Type, value.String()); err != nil {
			return err
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("чтение stdin: %w", err)
	}

	if err := writer.Flush(); err != nil {
		return err
	}

	// Hadoop Streaming читает stderr построчно и распознаёт строки
	// reporter:counter — так любая программа на любом языке отдаёт счётчики.
	if malformedCount > 0 {
		fmt.Fprintf(errOut, "reporter:counter:%s,%s,%d\n", counterGroup, malformed, malformedCount)
	}

	return nil
}

// runAggregate складывает значения одного ключа.
//
// final=true (reducer) печатает "тип<TAB>количество<TAB>сумма" — это итоговая
// таблица. final=false (combiner) печатает "тип<TAB>количество,сумма", потому
// что его выход обязан совпадать по формату с выходом mapper-а.
func runAggregate(in io.Reader, out, errOut io.Writer, final bool) error {
	scanner := newScanner(in)

	writer := bufio.NewWriterSize(out, 1<<16)
	defer writer.Flush()

	var (
		currentKey string
		current    events.Pair
		haveKey    bool
		badCount   int64
	)

	flush := func() error {
		if !haveKey {
			return nil
		}
		if final {
			_, err := fmt.Fprintf(writer, "%s\t%d\t%.2f\n", currentKey, current.Count, current.Sum)
			return err
		}
		_, err := fmt.Fprintf(writer, "%s\t%s\n", currentKey, current.String())
		return err
	}

	for scanner.Scan() {
		line := scanner.Text()

		parts := strings.Split(line, "\t")
		if len(parts) < 2 {
			badCount++
			continue
		}

		key := parts[0]
		pair, bad := events.Aggregate(parts[1:])
		badCount += int64(bad)

		// Hadoop Streaming гарантирует, что значения одного ключа идут
		// подряд, но лишняя проверка на смену ключа ничего не стоит.
		if !haveKey || key != currentKey {
			if err := flush(); err != nil {
				return err
			}
			currentKey = key
			current = events.Pair{}
			haveKey = true
		}

		current.Add(pair)
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("чтение stdin: %w", err)
	}

	if err := flush(); err != nil {
		return err
	}

	if err := writer.Flush(); err != nil {
		return err
	}

	if badCount > 0 {
		fmt.Fprintf(errOut, "reporter:counter:%s,%s,%d\n", counterGroup, badValues, badCount)
	}

	return nil
}

func newScanner(in io.Reader) *bufio.Scanner {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	return scanner
}
