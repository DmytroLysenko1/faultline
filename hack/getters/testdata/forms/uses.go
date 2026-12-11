package forms

type Port interface {
	Total() int
}

type holder struct {
	port Port
}

type Asserted struct{ total int }
type FromVar struct{ total int }
type FromAssign struct{ total int }
type FromCall struct{ total int }
type FromConversion struct{ total int }
type FromSlice struct{ total int }
type FromKeyed struct{ total int }
type FromPositional struct{ total int }
type FromReturn struct{ total int }
type FromLiteral struct{ total int }
type FromVariadic struct{ total int }
type FromMap struct{ total int }
type TestOnly struct{ total int }

func (a *Asserted) Total() int       { return a.total }
func (v *FromVar) Total() int        { return v.total }
func (a *FromAssign) Total() int     { return a.total }
func (c *FromCall) Total() int       { return c.total }
func (c *FromConversion) Total() int { return c.total }
func (s *FromSlice) Total() int      { return s.total }
func (k *FromKeyed) Total() int      { return k.total }
func (p *FromPositional) Total() int { return p.total }
func (r *FromReturn) Total() int     { return r.total }
func (l *FromLiteral) Total() int    { return l.total }
func (v *FromVariadic) Total() int   { return v.total }
func (m *FromMap) Total() int        { return m.total }
func (t *TestOnly) Total() int       { return t.total }

var _ Port = &Asserted{}

var viaVar Port = &FromVar{}

func take(port Port) Port {
	return port
}

func takeAll(ports ...Port) []Port {
	return ports
}

func wire() []Port {
	var assigned Port
	assigned = &FromAssign{}
	built := func() Port {
		return &FromLiteral{}
	}
	return []Port{
		viaVar,
		assigned,
		take(&FromCall{}),
		Port(&FromConversion{}),
		&FromSlice{},
		holder{port: &FromKeyed{}}.port,
		holder{&FromPositional{}}.port,
		built(),
		takeAll(&FromVariadic{})[0],
		map[string]Port{"key": &FromMap{}}["key"],
	}
}

func fromReturn() Port {
	return &FromReturn{}
}
