package membudget_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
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

func refusalText(t *testing.T, err error) string {
	t.Helper()
	report := fielderr.NewReport(inCapitals)
	report.Add(err)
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
				Each:  10 * size.MiB,
			}),
		},
	}
}

func credit(bytes int64) membudget.Contribution {
	return creditFrom(bytes, 48*size.MiB)
}

func creditFrom(bytes, least int64) membudget.Contribution {
	return membudget.Contribution{
		Name:  "credit",
		Bytes: bytes,
		Remedies: []membudget.Remedy{
			membudget.LowerTo(fieldCredit, membudget.Share{
				Bytes: bytes,
				Least: least,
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
	type args struct {
		limit int64
		parts []membudget.Contribution
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "one connection too many",
			args: args{
				limit: 100 * size.MiB,
				parts: []membudget.Contribution{connections(9)},
			},
			want: "worst-case memory exceeds the budget: 95.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 112MiB or reduce a part: " +
				"connections 95.0 MiB (lower PORT_CONNECTIONS to 8)",
		},
		{
			name: "one byte over takes a whole connection and a whole MiB",
			args: args{
				limit: 100 * size.MiB,
				parts: []membudget.Contribution{connections(3), credit(50 * size.MiB), fixed(1)},
			},
			want: "worst-case memory exceeds the budget: 85.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 101MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT to 49MiB), " +
				"connections 35.0 MiB (lower PORT_CONNECTIONS to 2), rest 0.0 MiB (fixed)",
		},
		{
			name: "the limit that fits is a whole number of MiB",
			args: args{
				limit: 99 * size.MiB,
				parts: []membudget.Contribution{fixed(85 * size.MiB)},
			},
			want: "worst-case memory exceeds the budget: 85.0 MiB > 85% of GOMEMLIMIT 99.0 MiB, " +
				"raise it to at least 100MiB or reduce a part: rest 85.0 MiB (fixed)",
		},
		{
			name: "the limit that fits counts the hundredth the share rounds away",
			args: args{
				limit: 101 * size.MiB,
				parts: []membudget.Contribution{fixed(90_020_186)},
			},
			want: "worst-case memory exceeds the budget: 85.8 MiB > 85% of GOMEMLIMIT 101.0 MiB, " +
				"raise it to at least 102MiB or reduce a part: rest 85.8 MiB (fixed)",
		},
		{
			name: "the lowest allowed value lies between two whole MiB",
			args: args{
				limit: 100 * size.MiB,
				parts: []membudget.Contribution{
					creditFrom(50*size.MiB, 48*size.MiB+512*size.KiB),
					fixed(36*size.MiB + 256*size.KiB),
				},
			},
			want: "worst-case memory exceeds the budget: 86.2 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 102MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT to 49664KiB), rest 36.2 MiB (fixed)",
		},
		{
			name: "the lowest allowed values still fit",
			args: args{
				limit: 100 * size.MiB,
				parts: []membudget.Contribution{connections(2), credit(50 * size.MiB), fixed(12 * size.MiB)},
			},
			want: "worst-case memory exceeds the budget: 87.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 103MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT to 48MiB), " +
				"connections 25.0 MiB (lower PORT_CONNECTIONS to 1), rest 12.0 MiB (fixed)",
		},
		{
			name: "no setting is enough alone",
			args: args{
				limit: 100 * size.MiB,
				parts: []membudget.Contribution{connections(1), credit(50 * size.MiB), fixed(23 * size.MiB)},
			},
			want: "worst-case memory exceeds the budget: 88.0 MiB > 85% of GOMEMLIMIT 100.0 MiB, " +
				"raise it to at least 104MiB or reduce a part: " +
				"credit 50.0 MiB (lower FEED_CREDIT, not enough alone), rest 23.0 MiB (fixed), " +
				"connections 15.0 MiB (PORT_CONNECTIONS is already at its lowest value)",
		},
		{
			name: "settings without a computed value",
			args: args{
				limit: 10 * size.MiB,
				parts: []membudget.Contribution{
					{
						Name:  "traces",
						Bytes: size.MiB,
						Remedies: []membudget.Remedy{
							membudget.Empty(fieldEndpoint),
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
			},
			want: "worst-case memory exceeds the budget: 10.0 MiB > 85% of GOMEMLIMIT 10.0 MiB, " +
				"raise it to at least 12MiB or reduce a part: " +
				"windows 9.0 MiB (lower FEED_CREDIT, PORT_CONNECTIONS or raise STREAM_WINDOW), " +
				"traces 1.0 MiB (empty TRACING_ENDPOINT)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "refusal", tt.want, refusalText(t, membudget.Check(tt.args.parts, tt.args.limit)))
		})
	}
}

type start struct {
	Container string
	Requested string
}

func (s start) enforce(worst int64) error {
	process := membudget.Process{
		Requested: membudget.Requested{
			Value: s.Requested,
			Set:   s.Requested != "",
		},
		ReadCgroup: membudgettest.NoCgroup,
		SetMemoryLimit: func(limit int64) int64 {
			return limit
		},
	}
	if s.Container != "" {
		process.ReadCgroup = membudgettest.CgroupFile(s.Container)
	}
	_, err := membudget.Enforce(process, testPolicy, []membudget.Contribution{fixed(worst)})
	return err
}

func TestTheAdvisedMemoryIsTheLeastTheNextStartAccepts(t *testing.T) {
	const (
		container1GiB    = "1073741824"
		container1529MiB = "1603272704"
		container1530MiB = "1604321280"
		container1531MiB = "1605369856"
		container1919MiB = "2012217344"
		container1920MiB = "2013265920"
		container1921MiB = "2014314496"
		container2GiB    = "2147483648"
	)
	type args struct {
		worst   int64
		refused start
	}
	tests := []struct {
		name  string
		args  args
		want  string
		fits  start
		short start
	}{
		{
			name: "no GOMEMLIMIT in a container that is too small",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Container: container1GiB,
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 816.0 MiB, " +
				"derived from the container memory 1024.0 MiB, raise that memory to at least 1920MiB " +
				"or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Container: container1920MiB,
			},
			short: start{
				Container: container1919MiB,
			},
		},
		{
			name: "no GOMEMLIMIT and a worst case just over what a whole MiB of container gives",
			args: args{
				worst: 1_363_673_105,
				refused: start{
					Container: container1920MiB,
				},
			},
			want: "worst-case memory exceeds the budget: 1300.5 MiB > 85% of GOMEMLIMIT 1530.0 MiB, " +
				"derived from the container memory 1920.0 MiB, raise that memory to at least 1921MiB " +
				"or reduce a part: rest 1300.5 MiB (fixed)",
			fits: start{
				Container: container1921MiB,
			},
			short: start{
				Container: container1920MiB,
			},
		},
		{
			name: "GOMEMLIMIT in a container below the limit that fits",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Container: container1529MiB,
					Requested: "1GiB",
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 1024.0 MiB, " +
				"raise it to at least 1530MiB and the container memory above that or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Container: container1531MiB,
				Requested: "1530MiB",
			},
			short: start{
				Container: container1531MiB,
				Requested: "1529MiB",
			},
		},
		{
			name: "GOMEMLIMIT in a container between the limit that fits and its next whole MiB",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Container: "1604000000",
					Requested: "1GiB",
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 1024.0 MiB, " +
				"raise it to at least 1530MiB and the container memory above that or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Container: container1531MiB,
				Requested: "1530MiB",
			},
			short: start{
				Container: container1531MiB,
				Requested: "1529MiB",
			},
		},
		{
			name: "GOMEMLIMIT in a container of exactly the limit that fits",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Container: container1530MiB,
					Requested: "1GiB",
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 1024.0 MiB, " +
				"raise it to at least 1530MiB or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Container: container1530MiB,
				Requested: "1530MiB",
			},
			short: start{
				Container: container1530MiB,
				Requested: "1529MiB",
			},
		},
		{
			name: "GOMEMLIMIT in a container above the limit that fits",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Container: container2GiB,
					Requested: "1GiB",
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 1024.0 MiB, " +
				"raise it to at least 1530MiB or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Container: container2GiB,
				Requested: "1530MiB",
			},
			short: start{
				Container: container2GiB,
				Requested: "1529MiB",
			},
		},
		{
			name: "GOMEMLIMIT with an unknown container limit",
			args: args{
				worst: 1300 * size.MiB,
				refused: start{
					Requested: "1GiB",
				},
			},
			want: "worst-case memory exceeds the budget: 1300.0 MiB > 85% of GOMEMLIMIT 1024.0 MiB, " +
				"raise it to at least 1530MiB or reduce a part: rest 1300.0 MiB (fixed)",
			fits: start{
				Requested: "1530MiB",
			},
			short: start{
				Requested: "1529MiB",
			},
		},
		{
			name: "no GOMEMLIMIT and an unknown container limit",
			args: args{
				worst: 1400 * size.MiB,
			},
			want: "worst-case memory exceeds the budget: 1400.0 MiB > 85% of GOMEMLIMIT 1632.0 MiB, " +
				"raise it to at least 1648MiB or reduce a part: rest 1400.0 MiB (fixed)",
			fits: start{
				Requested: "1648MiB",
			},
			short: start{
				Requested: "1647MiB",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "refusal", tt.want, refusalText(t, tt.args.refused.enforce(tt.args.worst)))
			if err := tt.fits.enforce(tt.args.worst); err != nil {
				t.Errorf("the start as advised is refused: %v", err)
			}
			if err := tt.short.enforce(tt.args.worst); !errors.Is(err, membudget.ErrOverBudget) {
				t.Errorf("the start with 1 MiB less = %v, want %v", err, membudget.ErrOverBudget)
			}
		})
	}
}

func TestAnAdviceWithoutAnExcessAsksForNothingLess(t *testing.T) {
	advice := membudget.Advice([]membudget.Remedy{
		membudget.LowerTo(fieldCredit, membudget.Share{
			Bytes: 2 * size.MiB,
			Least: size.MiB,
		}),
		membudget.Raise(fieldWindow),
	}, inCapitals)

	difftest.Assert(t, "advice", "lower FEED_CREDIT to 2MiB or raise STREAM_WINDOW", advice)
}
