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

	"google.golang.org/grpc"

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

const Component = "otlp"

const (
	layerName      = "otlp"
	stageListen    = "otlp/listen"
	stageTap       = "otlp/tap"
	stageAdmission = "otlp/admission"
	network        = "tcp"

	contributionConnections = "otlp connections"
)

type grpcServer interface {
	Serve(listener net.Listener) error
	GracefulStop()
	Stop()
}

type AuthSource interface {
	Authenticator() (*ingestauth.Authenticator, error)
	TokensGroup(ctx context.Context) slog.Attr
}

type Config struct {
	Address           netaddr.ListenAddress
	RequestsPerSecond int
	MaxConnections    int
	TLSCertFile       string
	TLSKeyFile        string
	MaxGrants         int
	Rules             *operation.Rules
	Journal           func() ingest.SpanJournal
	Clock             timeSource
	Logger            *slog.Logger
}

func (c *Config) listen() *otlp.Listen {
	return &otlp.Listen{
		Address:  c.Address,
		CertFile: c.TLSCertFile,
		KeyFile:  c.TLSKeyFile,
	}
}

func (c *Config) limits() otlp.IngestLimits {
	return otlp.IngestLimits{
		RequestsPerSecond: c.RequestsPerSecond,
		MaxConnections:    c.MaxConnections,
	}
}

type openListener func(ctx context.Context, network, address string) (net.Listener, error)

type receiver struct {
	config       Config
	certificate  *tls.Certificate
	auth         AuthSource
	openListener openListener
	sup          rolestack.Supervisor
	server       grpcServer
	published    atomic.Pointer[published]
}

type published struct {
	gate        *otlp.Tap
	checked     *ingestauth.Authenticator
	accepted    *ingest.AcceptBatch
	admitted    *admission.Admission
	connections *connlimit.Listener
}

func Layer(config *Config, auth AuthSource) (rolestack.Layer, error) {
	addresses := config.listen()
	certificate, listenErr := otlp.ListenCertificate(addresses)
	if err := errors.Join(listenErr, otlp.ValidateAdmission(config.limits(), addresses.HTTPEnabled())); err != nil {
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
		Components:  []string{Component},
		StopBudget:  httpstop.StopBudget(otlp.StopGrace),
		Contributions: func() []membudget.Contribution {
			return contributions
		},
		Listening: unit.listening,
	}, nil
}

func contributionsOf(config *Config) []membudget.Contribution {
	return []membudget.Contribution{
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
	listener, err := u.listen(ctx)
	if err != nil {
		return err
	}
	u.serve(listener, authenticator, books)
	return nil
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

func (u *receiver) listen(ctx context.Context) (*connlimit.Listener, error) {
	inner, err := u.openListener(ctx, network, u.config.Address.String())
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageListen,
			Err:   fmt.Errorf("listen otlp %s: %w", u.config.Address, err),
		}
	}
	return u.limit(inner)
}

func (u *receiver) listening() []rolestack.Listening {
	return []rolestack.Listening{
		{
			Component: Component,
			Address:   u.published.Load().connections.Addr().String(),
		},
	}
}

func (u *receiver) limit(inner net.Listener) (*connlimit.Listener, error) {
	limits := otlp.ConnectionLimits(u.config.MaxConnections)
	listener, err := connlimit.NewListener(inner, limits, u.config.Clock, u.config.Logger)
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageListen,
			Err:   errors.Join(err, inner.Close()),
		}
	}
	return listener, nil
}

func (u *receiver) serve(listener *connlimit.Listener, authenticator *ingestauth.Authenticator, books *admission.Admission) {
	options := u.options()
	guards := u.guards(listener, authenticator, books, options)
	accept := ingest.NewAcceptBatch(u.config.Journal(), operation.NewNormalizer(u.config.Rules))
	u.published.Store(&published{
		gate:        guards.Tap,
		checked:     authenticator,
		accepted:    accept,
		admitted:    books,
		connections: listener,
	})
	u.server = otlp.NewServer(accept, guards, options)
	u.sup.Spawn(Component, func() error {
		return rolestack.WithoutSentinel(u.server.Serve(listener), grpc.ErrServerStopped)
	})
}

func (u *receiver) guards(
	listener *connlimit.Listener,
	authenticator *ingestauth.Authenticator,
	books *admission.Admission,
	options otlp.Options,
) otlp.Guards {
	return otlp.Guards{
		Tap:         otlp.NewTap(authenticator, options),
		Admission:   books,
		Certificate: u.certificate,
		GRPC:        listener,
	}
}

func (u *receiver) options() otlp.Options {
	return otlp.DefaultOptions(u.config.Logger, u.config.Clock)
}

func (u *receiver) Stop(ctx context.Context) error {
	if u.server == nil {
		return nil
	}
	return httpstop.StopAndAwait(ctx, &httpstop.Running{
		Server: httpstop.Server{
			Soft:  httpstop.Blocking(u.server.GracefulStop),
			Hard:  u.hardStop,
			Grace: otlp.StopGrace,
		},
		Supervisor: u.sup,
		Component:  Component,
		Layer:      layerName,
		Logger:     u.config.Logger,
	})
}

func (u *receiver) hardStop() error {
	u.server.Stop()
	return nil
}

func (u *receiver) statsGroups(ctx context.Context) []slog.Attr {
	current := u.published.Load()
	if current == nil {
		return nil
	}
	return []slog.Attr{
		authGroup(current.gate.Stats(), current.checked.Stats(ctx), u.auth.TokensGroup(ctx)),
		ingestGroup(current.accepted.Stats()),
		admissionGroup(current.admitted.Stats()),
		connectionsGroup(current.connections.Stats()),
	}
}
