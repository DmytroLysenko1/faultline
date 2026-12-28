package selftraceunit

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

const (
	LayerName  = "tracing"
	stageStart = "tracing/start"
	traceFlush = 200 * time.Millisecond

	FieldEndpoint      fielderr.Name = "selftraceunit.Endpoint"
	FieldIngestAddress fielderr.Name = "selftraceunit.IngestAddress"
)

type Config struct {
	Endpoint      string
	IngestAddress netaddr.ListenAddress
	Logger        *slog.Logger
}

func (c *Config) Validate() error {
	if c.Endpoint == "" || !netaddr.Same(c.Endpoint, c.IngestAddress) {
		return nil
	}
	return &fielderr.Error{
		Field: FieldEndpoint,
		Err:   fmt.Errorf("%q %w", c.Endpoint, netaddr.ErrSameAddress),
		Bound: fielderr.Bound{
			Field: FieldIngestAddress,
		},
	}
}

type Tracing interface {
	TracerProvider() trace.TracerProvider
	Shutdown(ctx context.Context) error
}

type Opener func(ctx context.Context, endpoint string, logger *slog.Logger) (Tracing, error)

type Unit struct {
	Endpoint string
	Logger   *slog.Logger
	Open     Opener
	tracing  Tracing
}

func Layer(config Config) (rolestack.Layer, *Unit, error) {
	if err := config.Validate(); err != nil {
		return rolestack.Layer{}, nil, err
	}
	traced := &Unit{
		Endpoint: config.Endpoint,
		Logger:   config.Logger,
		Open:     provideTracing,
	}
	return rolestack.Layer{
		Name:       LayerName,
		Unit:       traced,
		StopBudget: traceFlush,
		Contributions: func() []membudget.Contribution {
			return contribution(config.Endpoint)
		},
	}, traced, nil
}

func contribution(endpoint string) []membudget.Contribution {
	if endpoint == "" {
		return nil
	}
	return []membudget.Contribution{
		{
			Name:  "self-tracing",
			Bytes: selftrace.WorstHeapBytes(),
			Remedies: []membudget.Remedy{
				membudget.Empty(FieldEndpoint),
			},
		},
	}
}

func (u *Unit) Start(ctx context.Context, _ rolestack.Supervisor) error {
	tracing, err := u.Open(ctx, u.Endpoint, u.Logger)
	if err != nil {
		return &rolestack.StageError{
			Stage: stageStart,
			Err:   err,
		}
	}
	u.tracing = tracing
	return nil
}

func provideTracing(ctx context.Context, endpoint string, logger *slog.Logger) (Tracing, error) {
	if endpoint == "" {
		return selftrace.Disabled(), nil
	}
	tracing, err := selftrace.New(ctx, endpoint, logger)
	if err != nil {
		return nil, fmt.Errorf("build self-tracing: %w", err)
	}
	return tracing, nil
}

func (u *Unit) Stop(ctx context.Context) error {
	if u.tracing == nil {
		return nil
	}
	if err := u.tracing.Shutdown(ctx); err != nil {
		u.Logger.WarnContext(ctx, rolestack.EventForcedStop, "layer", LayerName, "error", err)
	}
	return nil
}

func (u *Unit) TracerProvider() trace.TracerProvider {
	return u.tracing.TracerProvider()
}
