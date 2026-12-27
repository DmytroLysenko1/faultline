package natsunit

import (
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type stateSource string

const (
	sourceStream   stateSource = "stream"
	sourcePosition stateSource = "position"

	labelSeparator = "/"
	unreadSuffix   = "_unread"
)

type answer struct {
	usableAt time.Time
	reason   unreadReason
}

func (a answer) after(asked time.Time, err error) answer {
	if err != nil {
		a.reason = unreadReasonOf(err)
		return a
	}
	return answer{
		usableAt: asked,
	}
}

func (a answer) usable() bool {
	return a.reason == reasonNone
}

func (a answer) unread(now, started time.Time) selfalert.Measure {
	if a.usableAt.IsZero() {
		return selfalert.AtLeast(now.Sub(started).Seconds())
	}
	return selfalert.Exactly(now.Sub(a.usableAt).Seconds())
}

func (a answer) label(partition string, source stateSource) string {
	name := partition + labelSeparator + string(source)
	if a.usable() {
		return name
	}
	return name + labelSeparator + string(a.reason)
}

type observed struct {
	reading  *tail.Reading
	stream   answer
	position answer
}

func unobserved() *observed {
	never := answer{
		reason: reasonNotRead,
	}
	return &observed{
		stream:   never,
		position: never,
	}
}

func (o *observed) after(asked time.Time, reading *tail.Reading, err error) *observed {
	if err != nil {
		reading = o.reading
	}
	return &observed{
		reading:  reading,
		stream:   o.stream.after(asked, err),
		position: o.position,
	}
}

func (o *observed) fill(now time.Time) selfalert.Measure {
	if !o.reading.Fresh(now) {
		return selfalert.AtLeast(0)
	}
	return o.reading.Fill()
}

func (o *observed) streamAttrs(now time.Time) []slog.Attr {
	var attrs []slog.Attr
	if !o.stream.usable() {
		attrs = append(attrs, slog.String(string(sourceStream)+unreadSuffix, string(o.stream.reason)))
	}
	if !o.reading.Fresh(now) {
		return attrs
	}
	return append(attrs, readingAttrs(o.reading, now)...)
}

func readingAttrs(reading *tail.Reading, now time.Time) []slog.Attr {
	attrs := []slog.Attr{
		reading.AgeAttr(now),
		slog.Int64("bytes", reading.Bytes),
		slog.Int64("max_bytes", reading.MaxBytes),
		slog.Uint64("records", reading.Messages),
		slog.Uint64("first_sequence", reading.First),
		slog.Uint64("last_sequence", reading.Last),
		slog.String("leader", reading.Leader),
	}
	if fill := reading.Fill(); fill.Known() {
		attrs = append(attrs, slog.Float64("fill", fill.AtLeast))
	}
	if reading.Messages > 0 {
		attrs = append(attrs, slog.Float64("oldest_kept_seconds", reading.RecordAge(now, reading.FirstTime).Seconds()))
	}
	return attrs
}
