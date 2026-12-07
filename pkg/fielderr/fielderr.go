package fielderr

import (
	"errors"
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

type Error struct {
	Field      Name
	Err        error
	Bound      Bound
	SetInstead []Name
	Kind       error
	Inputs     []Name
}

func (e *Error) Error() string {
	return e.Render(keepName)
}

func (e *Error) leaf() *Error {
	return e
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
		return e.reason()
	}
	return string(rename(e.Field)) + fieldSeparator + e.reason()
}

func (e *Error) reason() string {
	return reasonOf(e.Err)
}

func reasonOf(err error) string {
	if err == nil {
		return noReason
	}
	return err.Error()
}

type NamedError struct {
	Field Name
	Err   error
}

func (n *NamedError) Error() string {
	return n.message(keepName)
}

func (n *NamedError) Unwrap() error {
	return n.Err
}

func (n *NamedError) message(rename func(name Name) Name) string {
	return string(rename(n.Field)) + fieldSeparator + reasonOf(n.Err)
}

func (n *NamedError) leaf() *Error {
	return &Error{
		Field: n.Field,
		Err:   n.Err,
	}
}

func Leaves(err error) []*Error {
	nodes := Nodes(err)
	if nodes == nil {
		return nil
	}
	leaves := make([]*Error, 0, len(nodes))
	for _, node := range nodes {
		leaves = append(leaves, Leaf(node))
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
	leaves := Leaves(err)
	within := make([]error, 0, len(leaves))
	for _, leaf := range leaves {
		kept := *leaf
		kept.Kind = errors.Join(kind, leaf.Kind)
		within = append(within, &kept)
	}
	return errors.Join(within...)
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

func Leaf(err error) *Error {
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
	message(rename func(name Name) Name) string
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

func keepName(name Name) Name {
	return name
}

func joinNames(names []Name, rename func(name Name) Name) string {
	text := make([]string, 0, len(names))
	for _, name := range names {
		text = append(text, string(rename(name)))
	}
	return strings.Join(text, nameSeparator)
}
