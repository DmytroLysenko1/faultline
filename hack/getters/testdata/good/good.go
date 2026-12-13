package good

type Journals struct {
	Journal string
	err     error
}

func (e *Journals) Unwrap() error {
	return e.err
}

type Ledger struct {
	opened string
}

func (l *Ledger) Opened() string {
	return l.opened
}

type opener interface {
	Opened() string
}

func describe(source opener) string {
	return source.Opened()
}

func Summary(ledger *Ledger) string {
	return describe(ledger)
}
