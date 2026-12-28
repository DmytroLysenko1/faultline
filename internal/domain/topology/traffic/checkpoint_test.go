package traffic_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	restoreJournals = 200
	trafficSection  = checkpoint.Tag(1)
	frontendHandle  = handle.Node(testNodes)
)

func generatedSubjects() *traffic.Subjects {
	known := &traffic.Subjects{}
	for node := range testNodes {
		known.Nodes = append(known.Nodes, telemetrytest.Service(fmt.Sprintf("svc-%d", node)))
	}
	known.Nodes = append(known.Nodes, telemetrytest.Service("frontend"))
	for edge := range testEdges {
		known.Edges = append(known.Edges, traffic.EdgeSubject{
			Caller: frontendHandle,
			Callee: handle.Node(edge % testNodes),
		})
	}
	return known
}

func trafficCheckpoint(t *testing.T, built *traffic.Traffic) []byte {
	t.Helper()
	var out bytes.Buffer
	w := checkpoint.NewWriter(&out, 1)
	w.Begin(trafficSection)
	built.WriteCheckpoint(w)
	w.End()
	if err := w.Err(); err != nil {
		t.Fatalf("write: %v", err)
	}
	return out.Bytes()
}

func restoreTraffic(t *testing.T, limits *traffic.Limits, known *traffic.Subjects, data []byte) (*harness, error) {
	t.Helper()
	log := &topologytest.WindowLog{}
	r := checkpoint.NewReader(bytes.NewReader(data))
	r.Begin(trafficSection)
	restored, err := traffic.Restore(limits, log, log, known, r)
	if err != nil {
		return nil, err
	}
	r.End()
	return &harness{
		t:       t,
		traffic: restored,
		log:     log,
	}, r.Finish()
}

type published struct {
	Windows []topologytest.LoggedWindow
	Late    []topologytest.LoggedLateness
	View    traffic.View
	Stats   traffic.Stats
}

func publishedBy(h *harness) published {
	return published{
		Windows: h.log.Windows,
		Late:    h.log.Late,
		View:    h.traffic.View(),
		Stats:   h.traffic.Stats(),
	}
}

func continueWith(h *harness, seed uint64, from time.Time) published {
	g := generator{rng: rand.New(rand.NewPCG(seed, seed))}
	*h.log = topologytest.WindowLog{}
	receivedAt := from
	for range batchesEach {
		receivedAt = receivedAt.Add(time.Duration(g.rng.IntN(maxStepSeconds)) * time.Second)
		g.batch(h, receivedAt)
		if g.chance(fireChance) {
			h.traffic.Fire()
		}
	}
	h.flush()
	return publishedBy(h)
}

func playFor(t *testing.T, seed uint64, limits *traffic.Limits, batches int) (*harness, time.Time) {
	t.Helper()
	h := newHarness(t, limits)
	g := generator{rng: rand.New(rand.NewPCG(seed, seed))}
	receivedAt := base
	for range batches {
		receivedAt = receivedAt.Add(time.Duration(g.rng.IntN(maxStepSeconds)) * time.Second)
		g.batch(h, receivedAt)
		if g.chance(fireChance) {
			h.traffic.Fire()
		}
	}
	return h, receivedAt
}

func TestRestoredTrafficContinuesLikeTheOriginal(t *testing.T) {
	for seed := range uint64(restoreJournals) {
		limits := testLimits()
		if seed%2 == 0 {
			limits.MaxSeries = smallSeries
		}
		original, last := playFor(t, seed, limits, int(seed%batchesEach))
		data := trafficCheckpoint(t, original.traffic)
		restored, err := restoreTraffic(t, limits, generatedSubjects(), data)
		if err != nil {
			t.Fatalf("seed %d: restore: %v", seed, err)
		}
		if !bytes.Equal(data, trafficCheckpoint(t, restored.traffic)) {
			t.Fatalf("seed %d: a restored traffic writes other bytes", seed)
		}
		restored.traffic.Continuity = original.traffic.Continuity.Clone()

		want := continueWith(original, seed+1, last)
		got := continueWith(restored, seed+1, last)

		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("seed %d (-original +restored):\n%s", seed, diff)
		}
	}
}

func TestTrafficRefusesABookOtherThanTheGraph(t *testing.T) {
	original, _ := playFor(t, 7, testLimits(), batchesEach)
	data := trafficCheckpoint(t, original.traffic)
	tests := []struct {
		name   string
		change func(known *traffic.Subjects)
	}{
		{name: "another service at a handle", change: func(known *traffic.Subjects) {
			known.Nodes[0] = telemetrytest.Service("elsewhere")
		}},
		{name: "another callee on an edge", change: func(known *traffic.Subjects) {
			known.Edges[0].Callee = handle.Node(testNodes - 1)
		}},
		{name: "fewer nodes than the book", change: func(known *traffic.Subjects) {
			known.Nodes = known.Nodes[:1]
		}},
		{name: "fewer edges than the views", change: func(known *traffic.Subjects) {
			known.Edges = known.Edges[:1]
		}},
		{name: "a zero service where the book has one", change: func(known *traffic.Subjects) {
			known.Nodes[1] = resource.ServiceRef{}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			known := generatedSubjects()
			tt.change(known)

			_, err := restoreTraffic(t, testLimits(), known, data)

			if !errors.Is(err, checkpoint.ErrCorrupt) {
				t.Errorf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestTrafficRefusesAnEngineThatStandsAheadOfTheWatermark(t *testing.T) {
	for _, engine := range []string{"subjects", "operations", "overflow"} {
		t.Run(engine, func(t *testing.T) {
			original, _ := playFor(t, 7, testLimits(), batchesEach)
			original.traffic.MoveOneEngine(engine, 1)

			_, err := restoreTraffic(t, testLimits(), generatedSubjects(), trafficCheckpoint(t, original.traffic))

			if !errors.Is(err, checkpoint.ErrCorrupt) {
				t.Errorf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func frontendAndCart() *traffic.Subjects {
	return &traffic.Subjects{
		Nodes: []resource.ServiceRef{telemetrytest.Service("frontend"), telemetrytest.Service("cart")},
		Edges: []traffic.EdgeSubject{
			{
				Caller: frontendNode,
				Callee: cartNode,
			},
		},
	}
}

func TestALateRowAfterARestoreShowsTheRateOfItsWholeWindow(t *testing.T) {
	type args struct {
		delay time.Duration
		moved time.Duration
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			name: "as written",
			args: args{
				delay: delay,
			},
		},
		{
			name: "as written with zero delay",
		},
		{
			name: "the newest receive time is 1 ns before the latest candidate",
			args: args{
				delay: delay,
				moved: -1,
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "the newest receive time lies before the closed window ended",
			args: args{
				delay: delay,
				moved: at(2).Sub(at(10).Add(delay)),
			},
			wantErr: checkpoint.ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			limits.Windows.Delay = tt.args.delay
			closed := at(10).Add(tt.args.delay)
			original := newHarness(t, limits)
			record := func(h *harness) func() {
				return func() {
					h.call(at(1), operation.Operation{}, false)
				}
			}
			original.batch(at(1), at(1), record(original))
			original.heartbeat(closed)
			original.traffic.MoveNewestReceiveTime(tt.args.moved)

			restored, err := restoreTraffic(t, limits, frontendAndCart(), trafficCheckpoint(t, original.traffic))

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if err := restored.traffic.Resume(original.traffic.Continuity, closed); err != nil {
				t.Fatalf("Resume: %v", err)
			}
			restored.batch(at(2), at(1), record(restored))
			late := restored.traffic.View().Edges[frontendCart].Final
			if late.Kind != red.PaneLate || late.Requests != 2 || late.Rate() != 0.2 {
				t.Errorf("two calls in a closed window of 10 s: kind %v, %d requests, %.2f/s; want late, 2 and 0.20/s",
					late.Kind, late.Requests, late.Rate())
			}
		})
	}
}

func TestTrafficRefusesAWindowOfASubjectTheBookDoesNotName(t *testing.T) {
	tests := map[string]func(built *traffic.Traffic){
		"node": func(built *traffic.Traffic) {
			built.ForgetNode(0)
		},
		"edge": func(built *traffic.Traffic) {
			built.ForgetEdge(0)
		},
		"neither a node nor an edge": func(built *traffic.Traffic) {
			built.RecordWithoutAKind(0)
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			original, _ := playFor(t, 7, testLimits(), batchesEach)
			change(original.traffic)

			_, err := restoreTraffic(t, testLimits(), generatedSubjects(), trafficCheckpoint(t, original.traffic))

			if !errors.Is(err, checkpoint.ErrCorrupt) {
				t.Errorf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestTrafficRefusesAPublishedWindowPastTheHorizon(t *testing.T) {
	windows := testLimits().Windows
	pick := map[string]func(view traffic.View) *red.WindowStats{
		"final of a node": func(view traffic.View) *red.WindowStats {
			return &view.Nodes[0].Final
		},
		"final of a node without a kind": func(view traffic.View) *red.WindowStats {
			view.Nodes[0].Final.Kind = 0
			return &view.Nodes[0].Final
		},
		"live of an edge": func(view traffic.View) *red.WindowStats {
			return &view.Edges[0].Live
		},
	}
	for name, published := range pick {
		t.Run(name, func(t *testing.T) {
			original, _ := playFor(t, 7, testLimits(), batchesEach)
			view := original.traffic.View()
			horizon := time.Duration(windows.Slots()) * windows.Size
			after := windows.WindowOf(view.Watermark.Time.Add(-windows.AllowedLateness)).Start.Add(horizon)
			tests := []struct {
				start   time.Time
				wantErr error
			}{
				{
					start: after.Add(-1),
				},
				{
					start:   after,
					wantErr: checkpoint.ErrCorrupt,
				},
			}
			for _, tt := range tests {
				published(view).StartUnixNano = tt.start.UnixNano()

				_, err := restoreTraffic(t, testLimits(), generatedSubjects(), trafficCheckpoint(t, original.traffic))

				if !errors.Is(err, tt.wantErr) {
					t.Errorf("start %s after the horizon: err = %v, want %v", tt.start.Sub(after), err, tt.wantErr)
				}
			}
		})
	}
}

func TestTrafficRestoreRefusesInvalidLimits(t *testing.T) {
	limits := testLimits()
	limits.EarlyFirePeriod = 0

	_, err := restoreTraffic(t, limits, generatedSubjects(), trafficCheckpoint(t, newHarness(t, testLimits()).traffic))

	if !errors.Is(err, traffic.ErrInvalidLimits) {
		t.Errorf("err = %v, want ErrInvalidLimits", err)
	}
}

func TestTrafficRestoreRefusesSmallerEngines(t *testing.T) {
	original, _ := playFor(t, 3, testLimits(), batchesEach)
	data := trafficCheckpoint(t, original.traffic)
	tests := []struct {
		name   string
		change func(*traffic.Limits)
	}{
		{name: "fewer series", change: func(l *traffic.Limits) { l.MaxSeries = 1 }},
		{name: "a smaller arena", change: func(l *traffic.Limits) { l.SketchEntries /= 2 }},
		{name: "fewer nodes", change: func(l *traffic.Limits) { l.MaxNodes = 1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := testLimits()
			tt.change(limits)

			_, err := restoreTraffic(t, limits, generatedSubjects(), data)

			if err == nil {
				t.Errorf("a smaller %s accepted the checkpoint", tt.name)
			}
		})
	}
}
