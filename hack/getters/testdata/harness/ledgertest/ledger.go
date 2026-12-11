package ledgertest

type Ledger struct {
	opened string
}

func (l *Ledger) Opened() string {
	return l.opened
}

type opener interface {
	Opened() string
}
