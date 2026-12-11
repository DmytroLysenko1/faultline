package beta

type tally struct {
	total int
}

func (t *tally) Add(delta int) {
	t.total += delta
}
