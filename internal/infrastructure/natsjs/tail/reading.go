package tail

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

const (
	FreshFor = time.Minute

	ageField = "reading_age_seconds"
)

var (
	ErrNoServerTime = errors.New("the stream answer carries no server time")
	ErrBeyondTail   = errors.New("a known position is beyond the journal tail")
	ErrRecordsGone  = errors.New("the journal lost records behind a known position")
)

type timeSource interface {
	Now() time.Time
}

type Reading struct {
	Partition  uint16
	TakenAt    time.Time
	AnsweredIn time.Duration
	ServerTime time.Time
	Created    time.Time
	First      uint64
	Last       uint64
	FirstTime  time.Time
	LastTime   time.Time
	Messages   uint64
	Bytes      int64
	MaxBytes   int64
	Leader     string
}

func Read(
	ctx context.Context,
	js jetstream.JetStream,
	streams natsjs.Topology,
	partition uint16,
	clock timeSource,
) (*Reading, error) {
	taken := clock.Now()
	info, err := natsjs.LeaderInfo(ctx, js, streams.Stream(partition))
	if err != nil {
		return nil, err
	}
	if info.TimeStamp.IsZero() {
		return nil, ErrNoServerTime
	}
	return &Reading{
		Partition:  partition,
		TakenAt:    taken,
		AnsweredIn: clock.Now().Sub(taken),
		ServerTime: info.TimeStamp,
		Created:    info.Created,
		First:      info.State.FirstSeq,
		Last:       info.State.LastSeq,
		FirstTime:  info.State.FirstTime,
		LastTime:   info.State.LastTime,
		Messages:   info.State.Msgs,
		Bytes:      natsjs.StoredBytes(info),
		MaxBytes:   info.Config.MaxBytes,
		Leader:     info.Cluster.Leader,
	}, nil
}

func Fresh(now, takenAt time.Time) bool {
	return selfalert.Recent(now, takenAt, FreshFor)
}

func (r *Reading) Fresh(now time.Time) bool {
	return r != nil && Fresh(now, r.TakenAt)
}

func (r *Reading) Age(now time.Time) time.Duration {
	return max(now.Sub(r.TakenAt), 0)
}

func (r *Reading) answeredAt() time.Time {
	return r.TakenAt.Add(r.AnsweredIn)
}

func (r *Reading) AgeAttr(now time.Time) slog.Attr {
	return slog.Float64(ageField, r.Age(now).Seconds())
}

func (r *Reading) FinishedBy(position uint64) bool {
	return position >= r.Last
}

func (r *Reading) Pending(position uint64) uint64 {
	return r.Last - min(r.Last, position)
}

func (r *Reading) Fill() selfalert.Measure {
	if r.MaxBytes <= 0 {
		return selfalert.AtLeast(0)
	}
	return selfalert.Exactly(float64(r.Bytes) / float64(r.MaxBytes))
}

func (r *Reading) RecordAge(now, stamp time.Time) time.Duration {
	if stamp.IsZero() || !r.Fresh(now) {
		return selfalert.Unbounded
	}
	return r.waitedSince(stamp) + r.Age(now)
}

func (r *Reading) lastingSince(stamp time.Time) selfalert.Measure {
	if stamp.IsZero() {
		return selfalert.AtLeast(0)
	}
	return selfalert.AtLeast(r.waitedSince(stamp).Seconds())
}

func (r *Reading) waitedSince(stamp time.Time) time.Duration {
	return max(r.ServerTime.Sub(stamp), 0)
}

func (r *Reading) refutes(known, position uint64) error {
	if err := BeyondTail(known, r.Last); err != nil {
		return err
	}
	return RecordsGone(position, r.First)
}

func BeyondTail(position, last uint64) error {
	if position > last {
		return ErrBeyondTail
	}
	return nil
}

func RecordsGone(position, first uint64) error {
	if first > position+1 {
		return ErrRecordsGone
	}
	return nil
}
