package a

type Reason int

const (
	Timeout Reason = iota
	Refused
	Corrupt
)

type reasonRow struct {
	reason    Reason
	name      string
	transient bool
}

func reasonRows() []reasonRow {
	return []reasonRow{
		{reason: Timeout, name: "timeout", transient: true},
		{reason: Refused, name: "refused", transient: true},
		{reason: Corrupt, name: "corrupt", transient: false},
	}
}

func (r Reason) Name() string {
	for _, row := range reasonRows() {
		if row.reason == r {
			return row.name
		}
	}
	return ""
}
