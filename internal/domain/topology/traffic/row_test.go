package traffic_test

import (
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

func TestARowCarriesTheLatencyOfASubjectAndTheNameOfAnOperation(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(5), at(5), func() {
		h.callPaths(perService+1, at(1))
	})
	h.flush()

	named := func(name string) topologytest.LoggedRow {
		subject := edgeSeries(traffic.SeriesSubject)
		return topologytest.LoggedRow{
			From:   base,
			Series: operationSeries(&subject, httpOperation(name)),
			Counts: red.Counts{
				Requests: 1,
			},
		}
	}
	want := []topologytest.LoggedRow{{
		From:   base,
		Series: edgeSeries(traffic.SeriesSubject),
		Counts: red.Counts{
			Requests: perService + 1,
		},
		Latency: topologytest.LatencyBins(t, callLatency, callLatency, callLatency, callLatency),
	}}
	for path := range perService {
		want = append(want, named(fmt.Sprintf("GET /item-%d", path)))
	}
	want = append(want, topologytest.LoggedRow{
		From:   base,
		Series: edgeSeries(traffic.SeriesOverflow),
		Counts: red.Counts{
			Requests: 1,
		},
	})
	if diff := cmp.Diff(want, h.log.Rows()); diff != "" {
		t.Errorf("rows of four operations, three of them admitted (-want +got):\n%s", diff)
	}
}
