package fielderr

import (
	"slices"
)

type Report struct {
	Rename   func(name Name) Name
	Failed   map[Name]bool
	Refusals []error
}

type lineError struct {
	Text  string
	Cause error
}

func (l *lineError) Error() string {
	return l.Text
}

func (l *lineError) Unwrap() error {
	return l.Cause
}

func NewReport(rename func(name Name) Name) *Report {
	return &Report{
		Rename: rename,
		Failed: map[Name]bool{},
	}
}

func (r *Report) Add(err error) {
	for _, node := range Nodes(err) {
		r.addNode(node)
	}
}

func (r *Report) addNode(node error) {
	leaf := leafOf(node)
	name := r.Rename(leaf.Field)
	if r.Failed[name] || r.anyFailed(leaf.Bound.Field) || r.anyFailed(leaf.Inputs...) {
		return
	}
	if name != "" {
		r.Failed[name] = true
	}
	r.Refusals = append(r.Refusals, &lineError{
		Text:  leaf.Render(r.Rename),
		Cause: node,
	})
}

func (r *Report) anyFailed(fields ...Name) bool {
	return slices.ContainsFunc(fields, func(field Name) bool {
		return r.Failed[r.Rename(field)]
	})
}
