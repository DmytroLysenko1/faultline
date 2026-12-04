package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	durationExample = "10s"
	minPort         = 1
	maxPort         = 65535
	signs           = "+-"
	addressFormat   = "host:port"
)

var (
	errEmpty        = errors.New("empty value, unset the variable to use the default")
	errInvalid      = errors.New("invalid")
	errOutOfRange   = errors.New("out of range")
	errSameAddress  = errors.New("must differ from")
	errAddress      = errors.New("invalid address")
	errUnknownLevel = errors.New("unknown log level")
	errEmptyHost    = errors.New("host is empty")
	errPort         = errors.New("port must be 1 … 65535")
	errWhitespace   = errors.New("contains whitespace")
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

type fieldEnvError struct {
	Text  string
	Field *fielderr.Error
}

func (f *fieldEnvError) Error() string {
	return f.Text
}

func (f *fieldEnvError) Unwrap() error {
	return f.Field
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

func (r *envReader) fail(name string, err error) {
	r.failed[name] = true
	r.errs = append(r.errs, fmt.Errorf("%s: %w", name, err))
}

func (r *envReader) value(name string) (string, bool) {
	raw, set := r.lookup(name)
	if set && raw == "" {
		r.fail(name, errEmpty)
		return "", false
	}
	return raw, set
}

func (r *envReader) size(name string, fallback, low, high int64) int64 {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	parsed, err := size.Parse(raw, size.ConfigUnits())
	if err != nil {
		r.fail(name, fmt.Errorf("%w size %q (%w), want e.g. %s", errInvalid, raw, err, size.Format(fallback)))
		return fallback
	}
	return within(r, name, parsed, fallback, low, high, size.Format)
}

func (r *envReader) count(name string, fallback, high int64) int {
	return r.countWithin(name, fallback, minCount, high)
}

func (r *envReader) countWithin(name string, fallback, low, high int64) int {
	raw, set := r.value(name)
	if !set {
		return int(fallback)
	}
	parsed, err := size.ParseUnsigned(raw)
	if err != nil {
		r.fail(name, fmt.Errorf("%w integer %q (%w), want e.g. %d", errInvalid, raw, err, fallback))
		return int(fallback)
	}
	return int(within(r, name, parsed, fallback, low, high, formatCount))
}

func (r *envReader) duration(name string, fallback, low, high time.Duration) time.Duration {
	raw, set := r.value(name)
	if !set {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || strings.ContainsAny(raw[:1], signs) {
		r.fail(name, fmt.Errorf("%w duration %q, want e.g. %s", errInvalid, raw, durationExample))
		return fallback
	}
	return within(r, name, parsed, fallback, low, high, time.Duration.String)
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
	if err := validateAddress(raw); err != nil {
		r.fail(name, fmt.Errorf("%w %q (%w), want %s", errAddress, raw, err, addressFormat))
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
		r.fail(name, fmt.Errorf("%w %q, want debug, info, warn or error", errUnknownLevel, raw))
		return fallback
	}
	return parsed
}

func (r *envReader) valid(name string, err error) {
	if r.failed[name] || err == nil {
		return
	}
	r.fail(name, err)
}

func (r *envReader) fields(err error) {
	names := fieldEnv()
	for _, invalid := range fielderr.Leaves(err) {
		r.failField(names, invalid)
	}
}

func (r *envReader) failField(names fieldNames, invalid *fielderr.Error) {
	name := names[invalid.Field]
	if r.failed[name] || r.failed[names[invalid.Bound.Field]] {
		return
	}
	if name != "" {
		r.failed[name] = true
	}
	failure := &fieldEnvError{
		Text:  invalid.Render(names.rename),
		Field: invalid,
	}
	r.errs = append(r.errs, failure)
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

func (r *envReader) load(certName, keyName string, pair tlsPair) *tls.Certificate {
	if pair.CertFile == "" || pair.KeyFile == "" {
		return nil
	}
	certificate, err := tls.LoadX509KeyPair(pair.CertFile, pair.KeyFile)
	if err != nil {
		r.fail(certName, fmt.Errorf("%w key pair with %s: %w", errInvalid, keyName, err))
		return nil
	}
	return &certificate
}

func (r *envReader) refuseRemoved(removed []removedVariable) {
	for _, variable := range removed {
		if _, set := r.lookup(variable.name); set {
			r.fail(variable.name, fmt.Errorf("%w, %s", errRemoved, variable.hint))
		}
	}
}

func (r *envReader) distinct(name, value, otherName, other string) {
	if r.failed[name] || r.failed[otherName] || value != other {
		return
	}
	r.fail(name, fmt.Errorf("%q %w %s", value, errSameAddress, otherName))
}

func within[T ~int64](r *envReader, name string, value, fallback, low, high T, format func(T) string) T {
	if value < low || value > high {
		r.fail(name, fmt.Errorf("%s %w, want %s … %s", format(value), errOutOfRange, format(low), format(high)))
		return fallback
	}
	return value
}

func formatCount(value int64) string {
	return strconv.FormatInt(value, 10)
}

func levels() map[string]slog.Level {
	return map[string]slog.Level{
		"debug": slog.LevelDebug,
		"info":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}
}

func validateAddress(raw string) error {
	if strings.ContainsFunc(raw, unicode.IsSpace) {
		return errWhitespace
	}
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		return err
	}
	if host == "" {
		return errEmptyHost
	}
	return validatePort(port)
}

func validatePort(port string) error {
	number, err := size.ParseUnsigned(port)
	if err != nil || number < minPort || number > maxPort {
		return errPort
	}
	return nil
}
