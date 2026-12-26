package profiling

import (
	"context"
	"errors"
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

var errReachable = errors.New("is not a loopback IP literal, profiles are served inside the pod only")

type Config struct {
	Address netaddr.ListenAddress
	Others  []netaddr.Listener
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
	served := &unit{
		config: *config,
		grace:  stopGrace,
	}
	return []rolestack.Layer{
		{
			Name:       layerName,
			Unit:       served,
			Components: []string{Component},
			StopBudget: httpstop.StopBudget(stopGrace),
			Listening: func() []rolestack.Listening {
				return rolestack.ListeningOn(Component, served.listener)
			},
		},
	}, nil
}

func (c *Config) validate() error {
	if !c.Address.Loopback() {
		return &fielderr.Error{
			Field: FieldAddress,
			Err:   fmt.Errorf("%q %w", c.Address, errReachable),
		}
	}
	served := netaddr.Listener{
		Field:   FieldAddress,
		Address: c.Address,
	}
	shared := make([]error, 0, len(c.Others))
	for _, other := range c.Others {
		shared = append(shared, netaddr.Distinct(other, served))
	}
	return errors.Join(shared...)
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
	u.handler = newHandler()
	u.server = newServer(profiles, u.handler)
	sup.Spawn(Component, func() error {
		return rolestack.WithoutSentinel(u.server.Serve(listener), http.ErrServerClosed)
	})
	return nil
}

func newServer(profiles context.Context, handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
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
	return errors.Join(u.handler.close(ctx), u.server.Shutdown(ctx))
}
