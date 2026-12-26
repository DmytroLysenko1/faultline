package otlpunit

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

type timeSource interface {
	Now() time.Time
}

const (
	Component      = "otlp"
	ComponentHTTP  = "otlp-http"
	componentFatal = "otlp-fatal"
)

const (
	layerName       = "otlp"
	stageListen     = "otlp/listen"
	stageListenHTTP = "otlp/listen_http"
	stageTap        = "otlp/tap"
	stageAdmission  = "otlp/admission"
	stageIngest     = "otlp/ingest"
	network         = "tcp"

	contributionConnections     = "otlp connections"
	contributionHTTPConnections = "otlp http connections"
)

type ingestServer interface {
	Shutdown(ctx context.Context) error
	Close() error
	Stats() otlp.IngestStats
}

type authSource interface {
	Authenticator() (*ingestauth.Authenticator, error)
	TokensGroup(ctx context.Context) slog.Attr
}

type Config struct {
	Address            netaddr.ListenAddress
	HTTPAddress        netaddr.ListenAddress
	RequestsPerSecond  int
	MaxConnections     int
	HTTPMaxConnections int
	TLSCertFile        string
	TLSKeyFile         string
	MaxGrants          int
	Rules              *operation.Rules
	Journal            func() ingest.SpanJournal
	Clock              timeSource
	Logger             *slog.Logger
}

func (c *Config) listen() *otlp.Listen {
	return &otlp.Listen{
		Address:     c.Address,
		HTTPAddress: c.HTTPAddress,
		CertFile:    c.TLSCertFile,
		KeyFile:     c.TLSKeyFile,
	}
}

func (c *Config) limits() otlp.IngestLimits {
	return otlp.IngestLimits{
		RequestsPerSecond:  c.RequestsPerSecond,
		MaxConnections:     c.MaxConnections,
		HTTPMaxConnections: c.HTTPMaxConnections,
	}
}

func (c *Config) validate(addresses *otlp.Listen) error {
	return errors.Join(addresses.Distinct(), otlp.ValidateAdmission(c.limits(), addresses.HTTPEnabled()))
}

type endpoint struct {
	Stage          string
	Address        netaddr.ListenAddress
	MaxConnections int
}

func (c *Config) endpoint() endpoint {
	return endpoint{
		Stage:          stageListen,
		Address:        c.Address,
		MaxConnections: c.MaxConnections,
	}
}

func (c *Config) endpointHTTP() endpoint {
	return endpoint{
		Stage:          stageListenHTTP,
		Address:        c.HTTPAddress,
		MaxConnections: c.HTTPMaxConnections,
	}
}

type openListener func(ctx context.Context, network, address string) (net.Listener, error)

type ports struct {
	GRPC *connlimit.Listener
	HTTP *connlimit.Listener
}

type receiver struct {
	config       Config
	certificate  *tls.Certificate
	auth         authSource
	openListener openListener
	sup          rolestack.Supervisor
	published    atomic.Pointer[published]
}

type published struct {
	gate     *otlp.Tap
	checked  *ingestauth.Authenticator
	accepted *ingest.AcceptBatch
	admitted *admission.Admission
	open     ports
	received ingestServer
}

func Layer(config *Config, auth authSource) (rolestack.Layer, error) {
	addresses := config.listen()
	certificate, listenErr := otlp.ListenCertificate(addresses)
	if err := errors.Join(listenErr, config.validate(addresses)); err != nil {
		return rolestack.Layer{}, err
	}
	unit := &receiver{
		config:       *config,
		certificate:  certificate,
		auth:         auth,
		openListener: new(net.ListenConfig).Listen,
	}
	contributions := contributionsOf(config)
	return rolestack.Layer{
		Name:        layerName,
		Unit:        unit,
		StatsGroups: unit.statsGroups,
		Components:  componentsOf(addresses),
		StopBudget:  httpstop.StopBudget(otlp.StopGrace),
		Contributions: func() []membudget.Contribution {
			return contributions
		},
		Listening: unit.listening,
	}, nil
}

func componentsOf(addresses *otlp.Listen) []string {
	if !addresses.HTTPEnabled() {
		return []string{Component, componentFatal}
	}
	return []string{Component, ComponentHTTP, componentFatal}
}

func contributionsOf(config *Config) []membudget.Contribution {
	return append([]membudget.Contribution{
		{
			Name:  "otlp requests",
			Bytes: otlp.WorstHeapBytes(),
		},
		{
			Name:  contributionConnections,
			Bytes: otlp.ConnectionsHeapBytes(config.MaxConnections),
		},
		{
			Name:  "admission tokens",
			Bytes: admission.GrantsHeapBytes(config.MaxGrants),
		},
	}, httpContributionsOf(config)...)
}

func httpContributionsOf(config *Config) []membudget.Contribution {
	if !config.listen().HTTPEnabled() {
		return nil
	}
	return []membudget.Contribution{
		{
			Name:  contributionHTTPConnections,
			Bytes: otlp.HTTPConnectionsHeapBytes(config.HTTPMaxConnections),
		},
	}
}

func (u *receiver) Start(ctx context.Context, sup rolestack.Supervisor) error {
	u.sup = sup
	authenticator, err := u.authenticator()
	if err != nil {
		return err
	}
	books, err := u.admission()
	if err != nil {
		return err
	}
	open, err := u.listen(ctx)
	if err != nil {
		return err
	}
	return u.serve(ctx, open, authenticator, books)
}

func (u *receiver) authenticator() (*ingestauth.Authenticator, error) {
	authenticator, err := u.auth.Authenticator()
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageTap,
			Err:   err,
		}
	}
	return authenticator, nil
}

func (u *receiver) admission() (*admission.Admission, error) {
	books, err := admission.New(otlp.AdmissionLimits(u.config.RequestsPerSecond), u.config.Clock)
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageAdmission,
			Err:   err,
		}
	}
	return books, nil
}

func (u *receiver) listen(ctx context.Context) (ports, error) {
	served, err := u.listenOn(ctx, u.config.endpoint())
	if err != nil || !u.config.listen().HTTPEnabled() {
		return ports{
			GRPC: served,
		}, err
	}
	servedHTTP, err := u.listenOn(ctx, u.config.endpointHTTP())
	if err != nil {
		return ports{}, errors.Join(err, served.Close())
	}
	return ports{
		GRPC: served,
		HTTP: servedHTTP,
	}, nil
}

func (u *receiver) listenOn(ctx context.Context, served endpoint) (*connlimit.Listener, error) {
	inner, err := u.openListener(ctx, network, served.Address.String())
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: served.Stage,
			Err:   fmt.Errorf("listen otlp %s: %w", served.Address, err),
		}
	}
	limits := otlp.ConnectionLimits(served.MaxConnections)
	listener, err := connlimit.NewListener(inner, limits, u.config.Clock, u.config.Logger)
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: served.Stage,
			Err:   errors.Join(err, inner.Close()),
		}
	}
	return listener, nil
}

func (u *receiver) listening() []rolestack.Listening {
	return u.published.Load().open.listening()
}

func (p ports) close() error {
	if p.HTTP == nil {
		return p.GRPC.Close()
	}
	return errors.Join(p.GRPC.Close(), p.HTTP.Close())
}

func (p ports) listening() []rolestack.Listening {
	if p.HTTP == nil {
		return []rolestack.Listening{listeningOn(Component, p.GRPC)}
	}
	return []rolestack.Listening{listeningOn(Component, p.GRPC), listeningOn(ComponentHTTP, p.HTTP)}
}

func listeningOn(component string, listener net.Listener) rolestack.Listening {
	return rolestack.Listening{
		Component: component,
		Address:   listener.Addr().String(),
	}
}

func (u *receiver) serve(
	ctx context.Context,
	open ports,
	authenticator *ingestauth.Authenticator,
	books *admission.Admission,
) error {
	options := u.options()
	guards := u.guards(open, authenticator, books, options)
	accept, received, err := u.ingest(ctx, guards, options)
	if err != nil {
		return &rolestack.StageError{
			Stage: stageIngest,
			Err:   errors.Join(err, open.close()),
		}
	}
	u.published.Store(&published{
		gate:     guards.Tap,
		checked:  authenticator,
		accepted: accept,
		admitted: books,
		open:     open,
		received: received,
	})
	u.spawn(open, received)
	return nil
}

func (u *receiver) ingest(
	ctx context.Context,
	guards otlp.Guards,
	options otlp.Options,
) (*ingest.AcceptBatch, *otlp.Ingest, error) {
	accept, err := ingest.NewAcceptBatch(u.config.Journal(), operation.NewNormalizer(u.config.Rules))
	if err != nil {
		return nil, nil, err
	}
	received, err := otlp.NewIngest(ctx, accept, guards, options)
	if err != nil {
		return nil, nil, err
	}
	return accept, received, nil
}

func (u *receiver) spawn(open ports, received *otlp.Ingest) {
	u.sup.Spawn(Component, received.ServeGRPC)
	if open.HTTP != nil {
		u.sup.Spawn(ComponentHTTP, received.ServeHTTP)
	}
	u.sup.Spawn(componentFatal, received.WatchFatal)
}

func (u *receiver) guards(
	open ports,
	authenticator *ingestauth.Authenticator,
	books *admission.Admission,
	options otlp.Options,
) otlp.Guards {
	return otlp.Guards{
		Tap:         otlp.NewTap(authenticator, options),
		Admission:   books,
		Certificate: u.certificate,
		GRPC:        open.GRPC,
		HTTP:        open.HTTP,
	}
}

func (u *receiver) options() otlp.Options {
	return otlp.DefaultOptions(u.config.Logger, u.config.Clock)
}

func (u *receiver) Stop(ctx context.Context) error {
	current := u.published.Load()
	if current == nil {
		return nil
	}
	return httpstop.StopAndAwait(ctx, &httpstop.Running{
		Server: httpstop.Server{
			Soft:  current.received.Shutdown,
			Hard:  current.received.Close,
			Grace: otlp.StopGrace,
		},
		Supervisor: u.sup,
		Component:  componentFatal,
		Layer:      layerName,
		Logger:     u.config.Logger,
	})
}

func (u *receiver) statsGroups(ctx context.Context) []slog.Attr {
	current := u.published.Load()
	received := current.received.Stats()
	return append([]slog.Attr{
		authGroup(current.gate.Stats(), current.checked.Stats(ctx), u.auth.TokensGroup(ctx)),
		ingestGroup(current.accepted.Stats(), received),
		failuresGroup(received),
		admissionGroup(current.admitted.Stats()),
		connectionsGroup(groupConnections, current.open.GRPC.Stats()),
	}, current.open.statsGroupsHTTP(received)...)
}

func (p ports) statsGroupsHTTP(received otlp.IngestStats) []slog.Attr {
	if p.HTTP == nil {
		return nil
	}
	return []slog.Attr{
		httpGroup(received),
		connectionsGroup(groupHTTPConnections, p.HTTP.Stats()),
	}
}
