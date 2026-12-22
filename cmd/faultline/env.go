package main

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	durationExample = "10s"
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

type listenParser func(address string) (netaddr.ListenAddress, error)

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
	report *fielderr.Report
}

func newEnvReader(lookup lookupFunc) *envReader {
	return &envReader{
		lookup: lookup,
		report: fielderr.NewReport(fieldEnv().rename),
	}
}

func (r *envReader) refuse(name string, err error) {
	r.report.Add(&fielderr.Error{
		Field: fielderr.Name(name),
		Err:   err,
	})
}

func (r *envReader) fail(name string, err error) {
	r.report.Add(&fielderr.UnmarkedError{
		Field: fielderr.Name(name),
		Err:   err,
	})
}

func (r *envReader) failed(name string) bool {
	return r.report.Failed[fielderr.Name(name)]
}

func (r *envReader) err() error {
	return errors.Join(r.report.Refusals...)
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
	if err != nil {
		r.refuse(name, fmt.Errorf("%w duration %q, want e.g. %s", errInvalid, raw, durationExample))
		return fallback
	}
	return parsed
}

func (r *envReader) requiredAddress(name, fallback string) netaddr.ListenAddress {
	return r.address(name, fallback, r.value, netaddr.ParseListen)
}

func (r *envReader) optionalAddress(name, fallback string) netaddr.ListenAddress {
	return r.address(name, fallback, r.lookup, netaddr.ParseOptionalListen)
}

func (r *envReader) address(name, fallback string, read lookupFunc, parse listenParser) netaddr.ListenAddress {
	raw, set := read(name)
	if !set {
		raw = fallback
	}
	parsed, err := parse(raw)
	return r.validAddress(name, raw, parsed, err)
}

func (r *envReader) endpoint(name string) string {
	raw, set := r.lookup(name)
	if !set || raw == "" {
		return ""
	}
	return r.validAddress(name, raw, raw, netaddr.Validate(raw))
}

func (r *envReader) validAddress[T any](name, raw string, parsed T, err error) T {
	if err != nil {
		var none T
		r.refuse(name, fmt.Errorf("%w %q (%w), want %s", errAddress, raw, err, addressFormat))
		return none
	}
	return parsed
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
	r.report.Add(err)
}

func fieldRefusal(err error) error {
	reader := newEnvReader(nil)
	reader.fields(err)
	return reader.err()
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
		CertFile: r.path(certName),
		KeyFile:  r.path(keyName),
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
