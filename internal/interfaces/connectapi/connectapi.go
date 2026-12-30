package connectapi

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/recovery"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/timeout"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/tracing"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

var ErrDependencyMissing = errors.New("a dependency of the api options is missing")

const (
	RequestTimeout          = 30 * time.Second
	SendTimeout             = 30 * time.Second
	SendMaxBytes            = 192 * size.MiB
	ReadMaxBytes            = size.MiB
	MaxConcurrentGetGraph   = 4
	MaxConcurrentReflection = 2
	DefaultResponseBudget   = 256 * size.MiB

	tracerName = "github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

type reflectionHandler func(*grpcreflect.Reflector, ...connect.HandlerOption) (string, http.Handler)

type Options struct {
	Timeout                 time.Duration
	SendTimeout             time.Duration
	SendMaxBytes            int
	ReadMaxBytes            int
	MaxConcurrent           int64
	MaxConcurrentReflection int64
	ResponseBudget          int64
	Unserved                *limit.Unserved
	Clock                   timeSource
	Logger                  *slog.Logger
	TracerProvider          trace.TracerProvider
}

func DefaultOptions(logger *slog.Logger) Options {
	return Options{
		Timeout:                 RequestTimeout,
		SendTimeout:             SendTimeout,
		SendMaxBytes:            SendMaxBytes,
		ReadMaxBytes:            ReadMaxBytes,
		MaxConcurrent:           MaxConcurrentGetGraph,
		MaxConcurrentReflection: MaxConcurrentReflection,
		ResponseBudget:          DefaultResponseBudget,
		Logger:                  logger,
		TracerProvider:          noop.NewTracerProvider(),
	}
}

func NewMux(graphs faultlinev1connect.GraphServiceHandler, options *Options) (*http.ServeMux, error) {
	if options.Unserved == nil || options.Clock == nil {
		return nil, ErrDependencyMissing
	}
	mux := http.NewServeMux()
	path, service := faultlinev1connect.NewGraphServiceHandler(graphs, graphOptions(options)...)
	mux.Handle(path, service)
	admitted, err := graphservice.NewAdmission(options.ResponseBudget, options.Unserved, service)
	if err != nil {
		return nil, fmt.Errorf("admit %s: %w", faultlinev1connect.GraphServiceGetGraphProcedure, err)
	}
	prompt := &promptBody{
		Next:     admitted,
		Clock:    options.Clock,
		Logger:   options.Logger,
		Failures: throttle.New(limit.LogInterval, options.Clock),
	}
	mux.Handle(faultlinev1connect.GraphServiceGetGraphProcedure, limit.New(prompt, options.MaxConcurrent, options.Unserved))
	mountReflection(mux, options)
	return mux, nil
}

func mountReflection(mux *http.ServeMux, options *Options) {
	reflector := grpcreflect.NewStaticReflector(faultlinev1connect.GraphServiceName)
	versions := []reflectionHandler{
		grpcreflect.NewHandlerV1,
		grpcreflect.NewHandlerV1Alpha,
	}
	for _, version := range versions {
		path, handler := version(reflector, reflectionOptions(options)...)
		mux.Handle(path, limit.New(handler, options.MaxConcurrentReflection, options.Unserved))
	}
}

func graphOptions(options *Options) []connect.HandlerOption {
	return []connect.HandlerOption{
		connect.WithInterceptors(
			tracing.Interceptor(options.TracerProvider.Tracer(tracerName)),
			timeout.Interceptor(options.Timeout),
			connect.UnaryInterceptorFunc(graphservice.CountDeadlines),
		),
		zippedAnswers(),
		connect.WithSendMaxBytes(options.SendMaxBytes),
		connect.WithReadMaxBytes(options.ReadMaxBytes),
		connect.WithRecover(recovery.Handler(options.Unserved, options.Clock, options.Logger)),
	}
}

func reflectionOptions(options *Options) []connect.HandlerOption {
	return []connect.HandlerOption{
		connect.WithReadMaxBytes(options.ReadMaxBytes),
		connect.WithRecover(recovery.Handler(options.Unserved, options.Clock, options.Logger)),
	}
}
