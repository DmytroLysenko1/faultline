package bad

type Journals struct {
	journal string
}

func (u *Journals) Opened() string {
	return u.journal
}
