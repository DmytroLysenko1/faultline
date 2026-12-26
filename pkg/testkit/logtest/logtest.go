package logtest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	LevelError = "ERROR"
	LevelWarn  = "WARN"
	LevelInfo  = "INFO"
)

type Buffer struct {
	StopOn Marker
	lock   sync.Mutex
	buffer bytes.Buffer
}

type Marker struct {
	Text string
	Stop context.CancelFunc
}

func (b *Buffer) Write(p []byte) (int, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.StopOn.seen(p)
	return b.buffer.Write(p)
}

func (m Marker) seen(line []byte) {
	if m.Text != "" && bytes.Contains(line, []byte(m.Text)) {
		m.Stop()
	}
}

func (b *Buffer) String() string {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.buffer.String()
}

func (b *Buffer) Records(t *testing.T) []map[string]any {
	t.Helper()
	b.lock.Lock()
	defer b.lock.Unlock()
	var records []map[string]any
	written := b.buffer.Bytes()
	complete := written[:bytes.LastIndexByte(written, '\n')+1]
	scanner := bufio.NewScanner(bytes.NewReader(complete))
	for scanner.Scan() {
		record := map[string]any{}
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatalf("log line is not JSON: %v", err)
		}
		records = append(records, record)
	}
	return records
}

func (b *Buffer) All(t *testing.T, name string) []map[string]any {
	t.Helper()
	var matched []map[string]any
	for _, record := range b.Records(t) {
		if record["msg"] == name {
			matched = append(matched, record)
		}
	}
	return matched
}

func (b *Buffer) Event(t *testing.T, name string) map[string]any {
	t.Helper()
	for _, record := range b.Records(t) {
		if record["msg"] == name {
			return record
		}
	}
	return nil
}

func Logger(logs *Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
}

type EventLog struct {
	lock   sync.Mutex
	events []string
}

func (l *EventLog) Add(event string) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.events = append(l.events, event)
}

func (l *EventLog) List() []string {
	l.lock.Lock()
	defer l.lock.Unlock()
	return slices.Clone(l.events)
}

func Messages(records []map[string]any) []string {
	return lo.Map(records, func(record map[string]any, _ int) string {
		message, _ := record["msg"].(string)
		return message
	})
}

func Values(records []map[string]any, key string) []any {
	return lo.Map(records, func(record map[string]any, _ int) any {
		return record[key]
	})
}

func Picked(records []map[string]any, keys ...string) []map[string]any {
	return lo.Map(records, func(record map[string]any, _ int) map[string]any {
		return lo.PickByKeys(record, keys)
	})
}

func PickedValues(values map[string]any, keys ...string) map[string]any {
	return Picked([]map[string]any{values}, keys...)[0]
}

func ErrorLines(t *testing.T, logs *Buffer) []map[string]any {
	t.Helper()
	return lo.Filter(logs.Records(t), func(record map[string]any, _ int) bool {
		return record["level"] == LevelError
	})
}

func AttrValue(attrs []slog.Attr, key string) string {
	for _, attr := range attrs {
		if attr.Key == key {
			return attr.Value.String()
		}
	}
	return ""
}

func AssertNoLine(t *testing.T, logs *Buffer, event string) {
	t.Helper()
	if found := logs.All(t, event); len(found) != 0 {
		t.Errorf("%s lines = %v, want none", event, found)
	}
}

func AssertErrors(t *testing.T, logs *Buffer, want ...string) {
	t.Helper()
	difftest.Assert(t, "error lines", want, Messages(ErrorLines(t, logs)))
}

func LineWith(t *testing.T, logs *Buffer, event, key, value string) func() bool {
	t.Helper()
	return func() bool {
		for _, record := range logs.All(t, event) {
			if record[key] == value {
				return true
			}
		}
		return false
	}
}

func AttrValues(attrs []slog.Attr) map[string]any {
	values := map[string]any{}
	for _, attr := range attrs {
		if attr.Value.Kind() == slog.KindGroup {
			values[attr.Key] = AttrValues(attr.Value.Group())
			continue
		}
		values[attr.Key] = attr.Value.Any()
	}
	return values
}
