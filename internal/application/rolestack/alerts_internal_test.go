package rolestack

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const specRaiseRatio = 0.01

func TestAlertLinesCarryTheirStateValuesAndReason(t *testing.T) {
	logs := &logtest.Buffer{}
	logTransitions(t.Context(), logtest.Logger(logs), []selfalert.Transition{
		{
			Event:  selfalert.LateDropRatioHigh,
			Raised: true,
			Reading: selfalert.Reading{
				Value:     0.02,
				Threshold: specRaiseRatio,
				Volume:    3_000,
			},
		},
		{
			Event:      selfalert.LateDropRatioHigh,
			LowTraffic: true,
			Reading: selfalert.Reading{
				Threshold: specRaiseRatio,
				Volume:    12,
			},
		},
	})
	var got []map[string]any
	for _, record := range logs.All(t, selfalert.LateDropRatioHigh) {
		delete(record, "time")
		got = append(got, record)
	}
	want := []map[string]any{
		{
			"msg": selfalert.LateDropRatioHigh, "level": logtest.LevelWarn, "state": "raised",
			"value": 0.02, "threshold": specRaiseRatio, "volume": 3000.0,
		},
		{
			"msg": selfalert.LateDropRatioHigh, "level": logtest.LevelInfo, "state": stateCleared,
			"value": 0.0, "threshold": specRaiseRatio, "volume": 12.0, "reason": reasonLowTraffic,
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("alert lines (-want +got):\n%s", diff)
	}
}

func TestAnAlertNamesAServiceWithoutANamespaceByItsNameAlone(t *testing.T) {
	logs := &logtest.Buffer{}
	logTransitions(t.Context(), logtest.Logger(logs), []selfalert.Transition{
		{
			Event:  selfalert.CardinalityLimitReached,
			Raised: true,
			Owners: []resource.ServiceRef{
				{
					Name: "checkout",
				},
				{
					Namespace: "otel-demo",
					Name:      "cart",
				},
			},
		},
	})

	got := logs.Event(t, selfalert.CardinalityLimitReached)["services"]

	if diff := cmp.Diff([]any{"checkout", "otel-demo/cart"}, got); diff != "" {
		t.Errorf("services (-want +got):\n%s", diff)
	}
}
