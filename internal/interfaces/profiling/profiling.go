package profiling

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	Component = "pprof"

	FieldAddress fielderr.Name = "profiling.Address"
)

const (
	layerName   = "pprof"
	stageListen = "pprof/listen"
	network     = "tcp"

	stopGrace         = 200 * time.Millisecond
	readHeaderTimeout = 5 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 30 * time.Second
)

type Config struct {
	Address netaddr.ListenAddress
	Others  []netaddr.Listener
	Clock   timeSource
	Logger  *slog.Logger
}

type unit struct {
	config         Config
	listener       net.Listener
	handler        *oneAtATime
	server         *http.Server
	grace          time.Duration
	cancelProfiles context.CancelFunc
	sup            rolestack.Supervisor
}

func Layers(config *Config) ([]rolestack.Layer, error) {
	if config.Address == (netaddr.ListenAddress{}) {
		return nil, nil
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	return []rolestack.Layer{newLayer(config, stopGrace)}, nil
}

func newLayer(config *Config, grace time.Duration) rolestack.Layer {
	served := &unit{
		config: *config,
		grace:  grace,
	}
	return rolestack.Layer{
		Name:       layerName,
		Unit:       served,
		Components: []string{Component},
		StopBudget: httpstop.StopBudget(served.grace),
		Listening: func() []rolestack.Listening {
			return []rolestack.Listening{rolestack.ListeningOn(Component, served.listener.Addr().String())}
		},
	}
}

func (c *Config) validate() error {
	if !c.Address.Loopback() {
		return &fielderr.Error{
			Field: FieldAddress,
			Err:   fmt.Errorf("%q %w, profiles are served inside the pod only", c.Address, netaddr.ErrNotLoopback),
		}
	}
	served := netaddr.Listener{
		Field:   FieldAddress,
		Address: c.Address,
	}
	return served.ApartFrom(c.Others)
}

func (u *unit) Start(ctx context.Context, sup rolestack.Supervisor) error {
	listener, err := new(net.ListenConfig).Listen(ctx, network, u.config.Address.String())
	if err != nil {
		return &rolestack.StageError{
			Stage: stageListen,
			Err:   fmt.Errorf("listen pprof %s: %w", u.config.Address, err),
		}
	}
	profiles, cancel := context.WithCancel(context.WithoutCancel(ctx))
	u.listener = listener
	u.cancelProfiles = cancel
	u.sup = sup
	u.handler = newHandler(u.config.Clock)
	u.server = newServer(profiles, u.handler, u.config.Logger)
	sup.Spawn(Component, func() error {
		return rolestack.WithoutSentinel(u.server.Serve(listener), http.ErrServerClosed)
	})
	return nil
}

func newServer(profiles context.Context, handler http.Handler, logger *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		BaseContext: func(net.Listener) context.Context {
			return profiles
		},
	}
}

func (u *unit) Stop(ctx context.Context) error {
	if u.server == nil {
		return nil
	}
	return httpstop.StopAndAwait(ctx, &httpstop.Running{
		Server: httpstop.Server{
			Soft:  u.shutdown,
			Hard:  u.server.Close,
			Grace: u.grace,
		},
		Supervisor: u.sup,
		Component:  Component,
		Layer:      layerName,
		Logger:     u.config.Logger,
	})
}

func (u *unit) shutdown(ctx context.Context) error {
	u.cancelProfiles()
	if err := u.handler.close(ctx); err != nil {
		return err
	}
	if err := u.server.Shutdown(ctx); err != nil {
		return fmt.Errorf("shut down pprof: %w", err)
	}
	return nil
}
