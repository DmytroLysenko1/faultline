package otlp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var ErrNoHTTPListener = errors.New("otlp http ingest has no listener")

type Ingest struct {
	guards         Guards
	grpcServer     *grpc.Server
	httpServer     *http.Server
	events         *events
	refusals       *httpEvents
	inFlight       *handlersInFlight
	cancelHandlers context.CancelFunc
	stopped        chan struct{}
	markStopped    func()
}

type IngestStats struct {
	Refused      map[string]uint64
	ServerErrors uint64
	Panics       uint64
	Interrupted  uint64
	Undecodable  uint64
}

func NewIngest(ctx context.Context, acceptor spanAcceptor, guards Guards, options Options) (*Ingest, error) {
	if err := errors.Join(guards.validate(), options.validate()); err != nil {
		return nil, err
	}
	shared := newEvents(options)
	handlers, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	stopped := make(chan struct{})
	ingest := &Ingest{
		guards:         guards,
		events:         shared,
		refusals:       newHTTPEvents(shared, options),
		inFlight:       newHandlersInFlight(),
		cancelHandlers: cancelHandlers,
		stopped:        stopped,
		markStopped: sync.OnceFunc(func() {
			close(stopped)
		}),
	}
	receiver := &traceReceiver{
		acceptor: acceptor,
	}
	ingest.buildServers(handlers, receiver, options)
	return ingest, nil
}

func (i *Ingest) buildServers(ctx context.Context, receiver exportAcceptor, options Options) {
	codec := decodeCodec(i.events)
	i.grpcServer = newGRPCServer(i.exportOn(i.guards.GRPC, receiver, options), i.guards, codec, options)
	if i.guards.HTTP == nil {
		return
	}
	handler := i.httpHandler(i.exportOn(i.guards.HTTP, receiver, options), codec)
	i.httpServer = newHTTPServer(ctx, handler, i.guards.Certificate, options)
}

func (i *Ingest) exportOn(port *connlimit.Listener, receiver exportAcceptor, options Options) guardedExport {
	return guardedExport{
		gate:        i.guards.Tap,
		connections: port,
		admission:   i.guards.Admission,
		receiver:    receiver,
		events:      i.events,
		holdLimit:   options.SlotHoldLimit,
	}
}

func (i *Ingest) httpHandler(export guardedExport, codec *decodelimit.Codec) *httpHandler {
	return &httpHandler{
		export:   export,
		events:   i.refusals,
		inFlight: i.inFlight,
		buffers:  mem.DefaultBufferPool(),
		codec:    codec,
	}
}

func (i *Ingest) ServeGRPC() error {
	if err := i.guards.servable(FieldAddress, i.guards.GRPC); err != nil {
		return err
	}
	return rolestack.WithoutSentinel(serveGRPC(i.grpcServer, i.guards.GRPC), grpc.ErrServerStopped)
}

func (i *Ingest) ServeHTTP() error {
	if i.guards.HTTP == nil {
		return ErrNoHTTPListener
	}
	if err := i.guards.servable(FieldHTTPAddress, i.guards.HTTP); err != nil {
		return err
	}
	return rolestack.WithoutSentinel(serveHTTP(i.httpServer, i.guards.HTTP), http.ErrServerClosed)
}

func (g Guards) servable(field fielderr.Name, port *connlimit.Listener) error {
	if g.Certificate != nil {
		return nil
	}
	if err := plaintextServed(field, port.Addr()); err != nil {
		return errors.Join(err, port.Close())
	}
	return nil
}

func (i *Ingest) Shutdown(ctx context.Context) error {
	finished, err := ctxtime.FinishedWithin(ctx, func() error {
		return i.shutdownServers(ctx)
	})
	if !finished || err != nil {
		return fmt.Errorf("drain the otlp servers: %w", err)
	}
	i.finish()
	return nil
}

func (i *Ingest) shutdownServers(ctx context.Context) error {
	var graceful sync.WaitGroup
	graceful.Go(i.grpcServer.GracefulStop)
	err := i.shutdownHTTP(ctx)
	graceful.Wait()
	return err
}

func (i *Ingest) shutdownHTTP(ctx context.Context) error {
	if i.httpServer == nil {
		return nil
	}
	if err := i.httpServer.Shutdown(ctx); err != nil {
		return fmt.Errorf("shut down the otlp http server: %w", err)
	}
	return nil
}

func (i *Ingest) Close() error {
	i.cancelHandlers()
	i.inFlight.close()
	i.guards.severConnections()
	var forced sync.WaitGroup
	forced.Go(i.grpcServer.Stop)
	err := i.closeHTTP()
	forced.Wait()
	i.finish()
	return err
}

func (g Guards) severConnections() {
	g.GRPC.Sever()
	if g.HTTP != nil {
		g.HTTP.Sever()
	}
}

func (i *Ingest) closeHTTP() error {
	if i.httpServer == nil {
		return nil
	}
	if err := i.httpServer.Close(); err != nil {
		return fmt.Errorf("close the otlp http server: %w", err)
	}
	return nil
}

func (i *Ingest) finish() {
	i.cancelHandlers()
	i.inFlight.close()
	i.inFlight.wait()
	i.markStopped()
}

func (i *Ingest) WatchFatal() error {
	select {
	case <-i.events.fatal:
		return ErrExecutePanicked
	case <-i.stopped:
		return i.events.panicOutcome()
	}
}

func (i *Ingest) Stats() IngestStats {
	return IngestStats{
		Refused:      i.refusals.counts(),
		ServerErrors: i.events.serverErrors.Load(),
		Panics:       i.events.panicCount.Load(),
		Interrupted:  i.events.interruptions.Load(),
		Undecodable:  i.events.undecodable.Load(),
	}
}
