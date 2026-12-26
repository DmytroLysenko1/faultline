package natsjs

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/dnslabel"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
	"github.com/DmytroLysenko1/faultline/pkg/keypair"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

var (
	ErrInvalidConnOptions = errors.New("nats connection settings were not built by NewConnSettings")
	errMissing            = errors.New("must be set")
	errNoClock            = errors.New("a clock is required")
	ErrURLShape           = errors.New("must be nats://host:port or tls://host:port")
	ErrURLUserinfo        = errors.New("carries credentials, keep them out of the url")
	ErrDuplicateURL       = errors.New("repeats an earlier url")
	ErrNoIdentity         = errors.New("required, or")
)

const (
	FieldURLs        fielderr.Name = "natsjs.URLs"
	FieldName        fielderr.Name = "natsjs.Name"
	FieldCredsFile   fielderr.Name = "natsjs.CredsFile" //nolint:gosec // G101: the name of a field that holds a file path
	FieldTLSCAFile   fielderr.Name = "natsjs.TLSCAFile"
	FieldTLSCertFile fielderr.Name = "natsjs.TLSCertFile"
	FieldTLSKeyFile  fielderr.Name = "natsjs.TLSKeyFile"
	FieldTimeouts    fielderr.Name = "natsjs.Timeouts"

	MinConnectTimeout = time.Second
	MaxConnectTimeout = time.Minute
)

type scheme string

const (
	plainScheme  scheme = "nats"
	tlsScheme    scheme = "tls"
	schemeSuffix        = "://"
)

type clock interface {
	Now() time.Time
}

type ConnOptions struct {
	URLs           []string
	CredsFile      string
	TLSCAFile      string
	TLSCertFile    string
	TLSKeyFile     string
	Name           string
	ConnectTimeout time.Duration
	Clock          clock
	Network        hostNetwork
	InboxPrefix    string
}

type ConnSettings struct {
	options *settled
}

type settled struct {
	ConnOptions
	Identity Identity
	logger   *slog.Logger
	reprobe  chan<- *Link
}

func (o *settled) dialBudget() time.Duration {
	return time.Duration(len(roles)) * o.ConnectTimeout * time.Duration(len(o.URLs))
}

func NewConnSettings(options *ConnOptions) (ConnSettings, error) {
	owned := *options
	owned.URLs = slices.Clone(options.URLs)
	identity, identityErr := owned.identity()
	if err := errors.Join(owned.checkFiles(), owned.checkWiring(), identityErr, owned.checkURLs()); err != nil {
		return ConnSettings{}, err
	}
	return ConnSettings{
		options: &settled{
			ConnOptions: owned,
			Identity:    identity,
			logger:      slog.New(slog.DiscardHandler),
		},
	}, nil
}

func (o *ConnOptions) identity() (Identity, error) {
	if o.CredsFile == "" && o.TLSCertFile == "" {
		return Identity{}, &fielderr.Error{
			Field:      FieldCredsFile,
			Err:        ErrNoIdentity,
			SetInstead: []fielderr.Name{FieldTLSCertFile, FieldTLSKeyFile},
		}
	}
	if o.TLSCertFile == "" || o.TLSKeyFile == "" {
		return Identity{}, nil
	}
	return o.certificateIdentity()
}

func (o *ConnOptions) certificateIdentity() (Identity, error) {
	pair, err := keypair.Load(keypair.Files{
		CertField: FieldTLSCertFile,
		KeyField:  FieldTLSKeyFile,
		CertFile:  o.TLSCertFile,
		KeyFile:   o.TLSKeyFile,
	})
	if err != nil {
		return Identity{}, err
	}
	if o.CredsFile != "" {
		return Identity{}, nil
	}
	return Identity{
		CertificateNames: CertificateNames(pair.Leaf),
	}, nil
}

func (s ConnSettings) WithLogger(logger *slog.Logger) ConnSettings {
	if s.options == nil || logger == nil {
		return s
	}
	copied := *s.options
	copied.logger = logger
	return ConnSettings{
		options: &copied,
	}
}

func (s ConnSettings) WithReprobe(reprobe chan<- *Link) ConnSettings {
	if s.options == nil {
		return s
	}
	copied := *s.options
	copied.reprobe = reprobe
	return ConnSettings{
		options: &copied,
	}
}

func (s ConnSettings) admitted() (*settled, error) {
	if s.options == nil {
		return nil, ErrInvalidConnOptions
	}
	return s.options, nil
}

func (o *ConnOptions) checkFiles() error {
	return errors.Join(checkFile(FieldCredsFile, o.CredsFile), checkFile(FieldTLSCAFile, o.TLSCAFile))
}

func checkFile(field fielderr.Name, path string) error {
	if path == "" {
		return nil
	}
	return filerefusal.FieldRefusal(field, filerefusal.Check(path))
}

func (o *ConnOptions) checkWiring() error {
	return errors.Join(o.checkName(), o.checkClock(), o.checkClientCertificate(), o.checkTimeouts())
}

func (o *ConnOptions) checkName() error {
	if o.Name == "" {
		return &fielderr.Error{
			Field: FieldName,
			Err:   errMissing,
		}
	}
	return ValidateName(o.Name)
}

func ValidateName(name string) error {
	if err := dnslabel.Check(name); err != nil {
		return &fielderr.Error{
			Field: FieldName,
			Err:   err,
		}
	}
	return nil
}

func (o *ConnOptions) checkClock() error {
	if o.Clock != nil {
		return nil
	}
	return errNoClock
}

func (o *ConnOptions) checkClientCertificate() error {
	return fielderr.RequiredTogether(FieldTLSCertFile, o.TLSCertFile, FieldTLSKeyFile, o.TLSKeyFile)
}

func (o *ConnOptions) checkTimeouts() error {
	return fielderr.Durations(FieldTimeouts).Between(MinConnectTimeout, MaxConnectTimeout).Check(o.ConnectTimeout)
}

func (o *ConnOptions) checkURLs() error {
	if len(o.URLs) == 0 {
		return &fielderr.Error{
			Field: FieldURLs,
			Err:   errMissing,
		}
	}
	broken := make([]error, 0, len(o.URLs))
	for index, raw := range o.URLs {
		broken = append(broken, o.checkURL(index, raw))
	}
	return errors.Join(broken...)
}

func (o *ConnOptions) checkURL(index int, raw string) error {
	parsed, err := parseURL(raw)
	if err != nil {
		return urlError(index, err)
	}
	if slices.Contains(o.URLs[:index], raw) {
		return urlError(index, ErrDuplicateURL)
	}
	if o.plaintextOffLoopback(parsed) {
		return &fielderr.Error{
			Field:      FieldURLs,
			Err:        fmt.Errorf("url %d %w and needs TLS, use tls:// or", index+1, netaddr.ErrNotLoopback),
			SetInstead: []fielderr.Name{FieldTLSCAFile},
			Inputs:     []fielderr.Name{FieldTLSCertFile},
		}
	}
	return nil
}

func (o *ConnOptions) plaintextOffLoopback(parsed *url.URL) bool {
	return o.TLSCAFile == "" &&
		o.TLSCertFile == "" &&
		scheme(parsed.Scheme) != tlsScheme &&
		!netaddr.LoopbackLiteral(parsed.Host)
}

func parseURL(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, ErrURLShape
	}
	if parsed.User != nil {
		return nil, ErrURLUserinfo
	}
	if err := checkShape(raw, parsed); err != nil {
		return nil, err
	}
	return parsed, nil
}

func checkShape(raw string, parsed *url.URL) error {
	if !slices.Contains(schemes(), scheme(parsed.Scheme)) || raw != parsed.Scheme+schemeSuffix+parsed.Host {
		return ErrURLShape
	}
	if err := netaddr.Validate(parsed.Host); err != nil {
		return fmt.Errorf("%w (%w)", ErrURLShape, err)
	}
	return nil
}

func urlError(index int, err error) error {
	return &fielderr.Error{
		Field: FieldURLs,
		Err:   fmt.Errorf("url %d %w", index+1, err),
	}
}

func schemes() []scheme {
	return []scheme{plainScheme, tlsScheme}
}
