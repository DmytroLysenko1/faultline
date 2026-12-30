package fielderr

import (
	"errors"
	"slices"
	"strings"
)

var (
	ErrBelow        = errors.New("must not be below")
	ErrAbove        = errors.New("must not be above")
	ErrNotPositive  = errors.New("must be positive")
	ErrRequiredWith = errors.New("required with")
	ErrRequired     = errors.New("required")
	ErrConfig       = errors.New("invalid config")
)

const (
	fieldSeparator = ": "
	partSeparator  = " "
	setPrefix      = "set "
	nameSeparator  = " and "
	boundOpen      = " ("
	boundClose     = ")"
	noReason       = "invalid"
)

type Name string

type Bound struct {
	Field Name
	Value string
}

type namedText interface {
	TextWith(rename func(name Name) Name) string
}

type Error struct {
	Field      Name
	Err        error
	Bound      Bound
	SetInstead []Name
	Kind       error
	Inputs     []Name
}

func (e *Error) Error() string {
	return e.Render(KeepName)
}

func (*Error) fieldNode() {}

func (e *Error) leaf() *Error {
	return e
}

func (e *Error) inputs() []Name {
	return slices.Concat([]Name{e.Bound.Field}, e.SetInstead, e.Inputs)
}

func (e *Error) Unwrap() []error {
	marks := []error{ErrConfig}
	if e.Kind != nil {
		marks = append(marks, e.Kind)
	}
	if e.Err != nil {
		marks = append(marks, e.Err)
	}
	return marks
}

func (e *Error) Render(rename func(name Name) Name) string {
	parts := []string{e.message(rename)}
	if e.Bound.Field != "" {
		parts = append(parts, e.Bound.render(rename))
	}
	if len(e.SetInstead) > 0 {
		parts = append(parts, setPrefix+joinNames(e.SetInstead, rename))
	}
	return strings.Join(parts, partSeparator)
}

func RequiredTogether(first Name, firstValue string, second Name, secondValue string) error {
	if firstValue != "" && secondValue == "" {
		return requiredWith(second, first)
	}
	if secondValue != "" && firstValue == "" {
		return requiredWith(first, second)
	}
	return nil
}

func requiredWith(missing, given Name) error {
	return &Error{
		Field: missing,
		Err:   ErrRequiredWith,
		Bound: Bound{
			Field: given,
		},
	}
}

func (b Bound) render(rename func(name Name) Name) string {
	if b.Value == "" {
		return string(rename(b.Field))
	}
	return string(rename(b.Field)) + boundOpen + b.Value + boundClose
}

func (e *Error) message(rename func(name Name) Name) string {
	if e.Field == "" {
		return reasonOf(e.Err, rename)
	}
	return string(rename(e.Field)) + fieldSeparator + reasonOf(e.Err, rename)
}

func reasonOf(err error, rename func(name Name) Name) string {
	if err == nil {
		return noReason
	}
	if named, ok := err.(namedText); ok {
		return named.TextWith(rename)
	}
	return err.Error()
}

type UnmarkedError struct {
	Field Name
	Err   error
}

func (u *UnmarkedError) Error() string {
	return u.message(KeepName)
}

func (u *UnmarkedError) Unwrap() error {
	return u.Err
}

func (u *UnmarkedError) message(rename func(name Name) Name) string {
	return string(rename(u.Field)) + fieldSeparator + reasonOf(u.Err, rename)
}

func (*UnmarkedError) fieldNode() {}

func (u *UnmarkedError) leaf() *Error {
	return &Error{
		Field: u.Field,
		Err:   u.Err,
	}
}

func Leaves(err error) []*Error {
	var leaves []*Error
	for _, node := range Nodes(err) {
		if refusal, ok := refusalAt(node); ok {
			leaves = append(leaves, refusal)
		}
	}
	return leaves
}

func Refused(err error) error {
	if err == nil {
		return nil
	}
	return &Error{
		Err: err,
	}
}

func Within(err error, kind error) error {
	nodes := Nodes(err)
	within := make([]error, 0, len(nodes))
	for _, node := range nodes {
		within = append(within, withKind(node, kind))
	}
	return errors.Join(within...)
}

func withKind(node error, kind error) error {
	refusal, ok := refusalAt(node)
	if !ok {
		return node
	}
	kinded := *refusal
	kinded.Kind = errors.Join(refusal.Kind, kind)
	return &rekinded{
		Chain: node,
		Leaf:  &kinded,
	}
}

type rekinded struct {
	Chain error
	Leaf  *Error
}

func (*rekinded) fieldNode() {}

func (r *rekinded) Error() string {
	return r.Chain.Error()
}

func (r *rekinded) Unwrap() []error {
	return []error{r.Leaf, r.Chain}
}

func refusalAt(node error) (*Error, bool) {
	leaf, ok := errors.AsType[leafError](node)
	if !ok {
		return nil, false
	}
	refusal, ok := leaf.(*Error)
	return refusal, ok
}

func Nodes(err error) []error {
	if err == nil {
		return nil
	}
	if branches := branchesBelow(err); branches != nil {
		return joinedNodes(branches)
	}
	return []error{err}
}

func leafOf(err error) *Error {
	node, ok := errors.AsType[leafError](err)
	if !ok {
		return &Error{
			Err: err,
		}
	}
	return node.leaf()
}

func branchesBelow(err error) []error {
	for node := err; node != nil && !isField(node); node = errors.Unwrap(node) {
		if joined, ok := node.(interface{ Unwrap() []error }); ok {
			return joined.Unwrap()
		}
	}
	return nil
}

type fieldNode interface {
	fieldNode()
}

type leafError interface {
	error
	leaf() *Error
}

func isField(err error) bool {
	_, ok := err.(fieldNode)
	return ok
}

func joinedNodes(children []error) []error {
	nodes := make([]error, 0, len(children))
	for _, child := range children {
		nodes = append(nodes, Nodes(child)...)
	}
	return nodes
}

func KeepName(name Name) Name {
	return name
}

func joinNames(names []Name, rename func(name Name) Name) string {
	text := make([]string, 0, len(names))
	for _, name := range names {
		text = append(text, string(rename(name)))
	}
	return strings.Join(text, nameSeparator)
}
