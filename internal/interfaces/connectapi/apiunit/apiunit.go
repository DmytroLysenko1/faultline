package apiunit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	Component      = "api"
	DefaultAddress = "127.0.0.1:8080"

	FieldAddress fielderr.Name = "apiunit.Address"
)

const (
	layerName   = "http"
	stageListen = "http/listen"
	stageProbe  = "http/probe_otlp"
	stageRoutes = "http/routes"

	contributionResponses = "api responses"

	shutdownGrace = 2 * time.Second

	network = "tcp"
)

type httpServer interface {
	Serve(listener net.Listener) error
	Shutdown(ctx context.Context) error
	Close() error
}

type Routes func(options *connectapi.Options) (http.Handler, error)

type tracerSource interface {
	TracerProvider() trace.TracerProvider
}

type Config struct {
	Address        netaddr.ListenAddress
	OTLPProbes     []netaddr.Listener
	ResponseBudget int64
	Tracer         tracerSource
	Logger         *slog.Logger

	leastResponseBudget int64
}

type openListener func(ctx context.Context, network, address string) (net.Listener, error)

type unit struct {
	config       Config
	routes       Routes
	openListener openListener
	listener     net.Listener
	sup          rolestack.Supervisor
	server       httpServer
}

func Layer(config *Config, routes Routes) (rolestack.Layer, error) {
	if err := config.apartFromOTLP(); err != nil {
		return rolestack.Layer{}, err
	}
	served := &unit{
		config:       *config,
		routes:       routes,
		openListener: new(net.ListenConfig).Listen,
	}
	return rolestack.Layer{
		Name:          layerName,
		Unit:          served,
		Components:    []string{Component},
		StopBudget:    httpstop.StopBudget(shutdownGrace),
		Contributions: config.contributions(),
		Listening:     served.listening,
	}, nil
}

func (c *Config) apartFromOTLP() error {
	served := netaddr.Listener{
		Field:   FieldAddress,
		Address: c.Address,
	}
	return served.ApartFrom(c.OTLPProbes)
}

func (c *Config) contributions() func() []membudget.Contribution {
	if c.ResponseBudget <= 0 {
		return nil
	}
	parts := []membudget.Contribution{
		{
			Name:  contributionResponses,
			Bytes: c.ResponseBudget,
			Remedies: []membudget.Remedy{
				membudget.LowerTo(graphservice.FieldResponseBudget, membudget.Share{
					Bytes: c.ResponseBudget,
					Least: c.leastResponseBudget,
					Unit:  membudget.MiB(),
				}),
			},
		},
	}
	return func() []membudget.Contribution {
		return parts
	}
}

func (u *unit) Start(ctx context.Context, sup rolestack.Supervisor) error {
	listener, err := u.listen(ctx)
	if err != nil {
		return err
	}
	server, err := u.config.newServer(u.routes)
	if err != nil {
		routesErr := &rolestack.StageError{
			Stage: stageRoutes,
			Err:   err,
		}
		return errors.Join(routesErr, listener.Close())
	}
	u.listener = listener
	u.serve(sup, server, listener)
	return nil
}

func (c *Config) newServer(routes Routes) (*http.Server, error) {
	options := connectapi.DefaultOptions(c.Logger)
	options.TracerProvider = c.Tracer.TracerProvider()
	options.ResponseBudget = c.ResponseBudget
	handler, err := routes(&options)
	if err != nil {
		return nil, err
	}
	return connectapi.NewServer(handler, &options), nil
}

func (u *unit) listening() []rolestack.Listening {
	return []rolestack.Listening{rolestack.ListeningOn(Component, u.listener.Addr().String())}
}

func (u *unit) serve(sup rolestack.Supervisor, server httpServer, listener net.Listener) {
	u.sup = sup
	u.server = server
	sup.Spawn(Component, func() error {
		return rolestack.WithoutSentinel(server.Serve(listener), http.ErrServerClosed)
	})
}

func (u *unit) listen(ctx context.Context) (net.Listener, error) {
	listener, err := u.openListener(ctx, network, u.config.Address.String())
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: stageListen,
			Err:   fmt.Errorf("listen api %s: %w", u.config.Address, err),
		}
	}
	if err := u.probeOTLP(ctx); err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	return listener, nil
}

func (u *unit) probeOTLP(ctx context.Context) error {
	for _, probe := range u.config.OTLPProbes {
		if err := probeListener(ctx, probe.Address); err != nil {
			return &rolestack.StageError{
				Stage: stageProbe,
				Err:   err,
			}
		}
	}
	return nil
}

func probeListener(ctx context.Context, address netaddr.ListenAddress) error {
	probe, err := new(net.ListenConfig).Listen(ctx, network, address.String())
	if err != nil {
		return fmt.Errorf("listen otlp %s: %w", address, err)
	}
	if err := probe.Close(); err != nil {
		return fmt.Errorf("close the otlp probe %s: %w", address, err)
	}
	return nil
}

func (u *unit) Stop(ctx context.Context) error {
	if u.server == nil {
		return nil
	}
	return httpstop.StopAndAwait(ctx, &httpstop.Running{
		Server: httpstop.Server{
			Soft:  u.server.Shutdown,
			Hard:  u.server.Close,
			Grace: shutdownGrace,
		},
		Supervisor: u.sup,
		Component:  Component,
		Layer:      layerName,
		Logger:     u.config.Logger,
	})
}
