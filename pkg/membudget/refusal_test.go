package membudget_test

import (
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	fieldConnections fielderr.Name = "port.Connections"
	fieldCredit      fielderr.Name = "feed.Credit"
	fieldWindow      fielderr.Name = "stream.Window"
	fieldEndpoint    fielderr.Name = "tracing.Endpoint"
)

func inCapitals(name fielderr.Name) fielderr.Name {
	return fielderr.Name(strings.ToUpper(strings.ReplaceAll(string(name), ".", "_")))
}

func refusalText(t *testing.T, limit int64, parts ...membudget.Contribution) string {
	t.Helper()
	report := fielderr.NewReport(inCapitals)
	report.Add(membudget.Check(parts, limit))
	if len(report.Refusals) != 1 {
		t.Fatalf("%d refusals, want 1: %v", len(report.Refusals), report.Refusals)
	}
	return report.Refusals[0].Error()
}

func connections(count int64) membudget.Contribution {
	return membudget.Contribution{
		Name:  "connections",
		Bytes: count*10*size.MiB + 5*size.MiB,
		Remedies: []membudget.Remedy{
			membudget.LowerTo(fieldConnections, membudget.Share{
				Bytes: count * 10 * size.MiB,
				Least: 10 * size.MiB,
				Unit: size.Unit{
					Bytes: 10 * size.MiB,
				},
			}),
		},
	}
}

func credit(bytes int64) membudget.Contribution {
	return membudget.Contribution{
		Name:  "credit",
		Bytes: bytes,
		Remedies: []membudget.Remedy{
			membudget.LowerTo(fieldCredit, membudget.Share{
				Bytes: bytes,
				Least: 48 * size.MiB,
				Unit:  membudget.MiB(),
			}),
		},
	}
}

func fixed(bytes int64) membudget.Contribution {
	return membudget.Contribution{
		Name:  "rest",
		Bytes: bytes,
	}
}

func TestARefusalSaysWhatToDoAboutEveryPart(t *testing.T) {
	tests := []struct {
		name  string
		limit int64
		parts []membudget.Contribution
		want  string
	}{
		{
			name:  "one connection too many",
			limit: 100 * size.MiB,
			parts: []membudget.Contribution{connections(9)},
			want: "worst-case memory exceeds the budget: 95.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 112MiB or reduce a part: " +
				"connections 95.0 MiB (lower PORT_CONNECTIONS to 8)",
		},
		{
			name:  "one byte over takes a whole connection and a whole MiB",
			limit: 100 * size.MiB,
			parts: []membudget.Contribution{connections(3), credit(50 * size.MiB), fixed(1)},
			want: "worst-case memory exceeds the budget: 85.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 101MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT to 49MiB), " +
				"connections 35.0 MiB (lower PORT_CONNECTIONS to 2), rest 0.0 MiB (fixed)",
		},
		{
			name:  "the limit that fits is a whole number of MiB",
			limit: 99 * size.MiB,
			parts: []membudget.Contribution{fixed(85 * size.MiB)},
			want: "worst-case memory exceeds the budget: 85.0 MiB > 85% of GOMEMLIMIT 99.0 MiB, " +
				"raise it to at least 100MiB or reduce a part: rest 85.0 MiB (fixed)",
		},
		{
			name:  "the lowest allowed values still fit",
			limit: 100 * size.MiB,
			parts: []membudget.Contribution{connections(2), credit(50 * size.MiB), fixed(12 * size.MiB)},
			want: "worst-case memory exceeds the budget: 87.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 103MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT to 48MiB), " +
				"connections 25.0 MiB (lower PORT_CONNECTIONS to 1), rest 12.0 MiB (fixed)",
		},
		{
			name:  "no setting is enough alone",
			limit: 100 * size.MiB,
			parts: []membudget.Contribution{connections(1), credit(50 * size.MiB), fixed(23 * size.MiB)},
			want: "worst-case memory exceeds the budget: 88.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 104MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT, not enough alone), rest 23.0 MiB (fixed), " +
				"connections 15.0 MiB (lower PORT_CONNECTIONS, not enough alone)",
		},
		{
			name:  "settings without a computed value",
			limit: 10 * size.MiB,
			parts: []membudget.Contribution{
				{
					Name:  "traces",
					Bytes: size.MiB,
					Remedies: []membudget.Remedy{
						membudget.Unset(fieldEndpoint),
					},
				},
				{
					Name:  "windows",
					Bytes: 9 * size.MiB,
					Remedies: []membudget.Remedy{
						membudget.Lower(fieldCredit, fieldConnections),
						membudget.Raise(fieldWindow),
					},
				},
			},
			want: "worst-case memory exceeds the budget: 10.0 MiB > 85% of GOMEMLIMIT 10.0 MiB, " +
				"raise it to at least 12MiB or reduce a part: " +
				"windows 9.0 MiB (lower FEED_CREDIT, PORT_CONNECTIONS or raise STREAM_WINDOW), " +
				"traces 1.0 MiB (unset TRACING_ENDPOINT)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "refusal", tt.want, refusalText(t, tt.limit, tt.parts...))
		})
	}
}
