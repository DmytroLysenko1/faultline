package alpha

type counter struct {
	total int
}

func (c *counter) Add(n int) {
	c.total += n
}
