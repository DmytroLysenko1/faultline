package fielderr

import (
	"errors"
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
	if !admit(leaf, r.Failed, r.Rename) {
		return
	}
	r.Refusals = append(r.Refusals, &lineError{
		Text:  leaf.Render(r.Rename),
		Cause: node,
	})
}

func Independent(errs ...error) error {
	failed := map[Name]bool{}
	var kept []error
	for _, node := range Nodes(errors.Join(errs...)) {
		if admit(leafOf(node), failed, keepName) {
			kept = append(kept, node)
		}
	}
	return errors.Join(kept...)
}

func admit(leaf *Error, failed map[Name]bool, rename func(name Name) Name) bool {
	name := rename(leaf.Field)
	if failed[name] || slices.ContainsFunc(leaf.inputs(), func(input Name) bool {
		return failed[rename(input)]
	}) {
		return false
	}
	if name != "" {
		failed[name] = true
	}
	return true
}
