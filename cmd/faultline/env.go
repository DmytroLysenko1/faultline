package main

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	durationExample = "10s"
	signs           = "+-"
	addressFormat   = "host:port"
)

var (
	errEmpty        = errors.New("empty value, unset the variable to use the default")
	errInvalid      = errors.New("invalid")
	errAddress      = errors.New("invalid address")
	errUnknownLevel = errors.New("unknown log level")
	errRemoved      = errors.New("removed")
)

type lookupFunc func(name string) (string, bool)

type fieldNames map[fielderr.Name]string

func (n fieldNames) rename(name fielderr.Name) fielderr.Name {
	env, known := n[name]
	if !known {
		return name
	}
	return fielderr.Name(env)
}

type tlsPair struct {
	CertFile string
	KeyFile  string
}

type envReader struct {
	lookup lookupFunc
	errs   []error
	failed map[string]bool
}

func newEnvReader(lookup lookupFunc) *envReader {
	return &envReader{
		lookup: lookup,
		failed: map[string]bool{},
	}
}

func (r *envReader) refuse(name string, err error) {
	r.failed[name] = true
	r.errs = append(r.errs, &fielderr.Error{
		Field: fielderr.Name(name),
		Err:   err,
	})
}

func (r *envReader) fail(name string, err error) {
	r.failed[name] = true
	r.errs = append(r.errs, &fielderr.NamedError{
		Field: fielderr.Name(name),
		Err:   err,
	})
}

func (r *envReader) value(name string) (string, bool) {
	raw, set := r.lookup(name)
	if set && raw == "" {
		r.refuse(name, errEmpty)
		return "", false
	}
	return raw, set
}

func (r *envReader) rawSize(name string, fallback int64) int64 {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	parsed, err := size.Parse(raw, size.ConfigUnits())
	if err != nil {
		r.refuse(name, fmt.Errorf("%w size %q (%w), want e.g. %s", errInvalid, raw, err, size.Format(fallback)))
		return fallback
	}
	return parsed
}

func (r *envReader) rawCount(name string, fallback int64) int {
	raw, set := r.value(name)
	if !set {
		return int(fallback)
	}
	parsed, err := size.ParseUnsigned(raw)
	if err != nil {
		r.refuse(name, fmt.Errorf("%w integer %q (%w), want e.g. %d", errInvalid, raw, err, fallback))
		return int(fallback)
	}
	return int(parsed)
}

func (r *envReader) rawDuration(name string, fallback time.Duration) time.Duration {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || strings.ContainsAny(raw[:1], signs) {
		r.refuse(name, fmt.Errorf("%w duration %q, want e.g. %s", errInvalid, raw, durationExample))
		return fallback
	}
	return parsed
}

func (r *envReader) address(name, fallback string) string {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	return r.validAddress(name, raw, fallback)
}

func (r *envReader) endpoint(name string) string {
	raw, set := r.lookup(name)
	if !set || raw == "" {
		return ""
	}
	return r.validAddress(name, raw, "")
}

func (r *envReader) validAddress(name, raw, fallback string) string {
	if err := netaddr.Validate(raw); err != nil {
		r.refuse(name, fmt.Errorf("%w %q (%w), want %s", errAddress, raw, err, addressFormat))
		return fallback
	}
	return raw
}

func (r *envReader) level(name string, fallback slog.Level) slog.Level {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	parsed, found := levels()[raw]
	if !found {
		r.refuse(name, fmt.Errorf("%w %q, want debug, info, warn or error", errUnknownLevel, raw))
		return fallback
	}
	return parsed
}

func (r *envReader) fields(err error) {
	names := fieldEnv()
	for _, node := range fielderr.Nodes(err) {
		r.failField(names, node)
	}
}

type renamedFieldError struct {
	Text  string
	Cause error
}

func (r *renamedFieldError) Error() string {
	return r.Text
}

func (r *renamedFieldError) Unwrap() error {
	return r.Cause
}

func (r *envReader) anyFailed(names fieldNames, fields ...fielderr.Name) bool {
	return slices.ContainsFunc(fields, func(field fielderr.Name) bool {
		return r.failed[string(names.rename(field))]
	})
}

func fieldRefusal(err error) error {
	reader := newEnvReader(nil)
	reader.fields(err)
	return errors.Join(reader.errs...)
}

func (r *envReader) failField(names fieldNames, node error) {
	invalid := fielderr.Leaf(node)
	name := string(names.rename(invalid.Field))
	if r.failed[name] || r.anyFailed(names, invalid.Bound.Field) || r.anyFailed(names, invalid.Inputs...) {
		return
	}
	if name != "" {
		r.failed[name] = true
	}
	r.errs = append(r.errs, &renamedFieldError{
		Text:  invalid.Render(names.rename),
		Cause: node,
	})
}

func (r *envReader) path(name string) string {
	raw, set := r.value(name)
	if !set {
		return ""
	}
	return raw
}

func (r *envReader) tlsFiles(certName, keyName string) tlsPair {
	return tlsPair{
		CertFile: r.file(certName),
		KeyFile:  r.file(keyName),
	}
}

func (r *envReader) refuseRemoved(removed []removedVariable) {
	for _, variable := range removed {
		if _, set := r.lookup(variable.name); set {
			r.refuse(variable.name, fmt.Errorf("%w, %s", errRemoved, variable.hint))
		}
	}
}

func levels() map[string]slog.Level {
	return map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}
}
