package selfalert

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const listedOwners = 16

type Sample struct {
	Now         time.Time
	Graph       *Graph
	Tokens      *Tokens
	TokenBucket *TokenBucket
	TokenEpoch  *TokenEpoch
	TokenGrants *TokenGrants
	Writes      *Writes
	WriteRights *WriteRights
	Reads       *Reads
	Feed        *Feed
	Checkpoint  *Checkpoint
	Stream      *Stream
}

type Graph struct {
	Watermark          time.Time
	WatermarkKnown     bool
	OwnersOverLimit    int
	Owners             []resource.ServiceRef
	SeriesLimitReached bool
	Counted            Totals
}

type Totals struct {
	Offered           uint64
	Reassigned        uint64
	LateDropped       uint64
	DroppedSamples    uint64
	CollapsedAdds     uint64
	PairingEvicted    uint64
	TombstonesEvicted uint64
	LeftOutOfGraph    uint64
}

type Tokens struct {
	Stale bool
}

type TokenBucket struct {
	RevokeBlocked bool
	Drifted       bool
}

type TokenEpoch struct {
	Regressed bool
	Changes   uint64
}

type TokenGrants struct {
	MassRevokes uint64
}

type Writes struct {
	ProbeStale bool
}

type WriteRights struct {
	NotDenied bool
}

type Reads struct {
	Unread []Measure
}

type Feed struct {
	Lags            []Measure
	GapRecords      uint64
	PoisonRecords   uint64
	ConflictsUnread uint64
}

type Checkpoint struct {
	Unsecured []Measure
}

type Stream struct {
	Fills []Measure
}

func TotalsOf(snapshot *topology.Snapshot) Totals {
	traffic, pairing, limited := &snapshot.TrafficStats, &snapshot.PairingStats, &snapshot.GraphStats
	return Totals{
		Offered:           traffic.Subjects.Offered,
		Reassigned:        traffic.Subjects.Reassigned,
		LateDropped:       traffic.Subjects.LateDropped,
		DroppedSamples:    traffic.Sketch.DroppedSamples,
		CollapsedAdds:     traffic.Sketch.CollapsedAdds,
		PairingEvicted:    pairing.Evicted,
		TombstonesEvicted: pairing.TombstoneEvicted,
		LeftOutOfGraph:    limited.GraphOverflow + limited.UnansweredOverflow + limited.NodeOverflow,
	}
}

func (t Totals) since(restored Totals) Totals {
	return Totals{
		Offered:           grown(t.Offered, restored.Offered),
		Reassigned:        grown(t.Reassigned, restored.Reassigned),
		LateDropped:       grown(t.LateDropped, restored.LateDropped),
		DroppedSamples:    grown(t.DroppedSamples, restored.DroppedSamples),
		CollapsedAdds:     grown(t.CollapsedAdds, restored.CollapsedAdds),
		PairingEvicted:    grown(t.PairingEvicted, restored.PairingEvicted),
		TombstonesEvicted: grown(t.TombstonesEvicted, restored.TombstonesEvicted),
		LeftOutOfGraph:    grown(t.LeftOutOfGraph, restored.LeftOutOfGraph),
	}
}

func grown(current, previous uint64) uint64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (s *Sample) Observe(snapshot *topology.Snapshot, restored Totals) {
	stats := &snapshot.TrafficStats
	s.Graph = &Graph{
		Watermark:          snapshot.Watermark,
		WatermarkKnown:     snapshot.WatermarkKnown,
		OwnersOverLimit:    stats.Cardinality.OwnersOverLimit,
		Owners:             stats.OwnersOverLimit[:min(len(stats.OwnersOverLimit), listedOwners)],
		SeriesLimitReached: stats.SeriesLimitReached,
		Counted:            TotalsOf(snapshot).since(restored),
	}
}
