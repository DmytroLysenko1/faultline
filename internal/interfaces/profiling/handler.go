package profiling

import (
	"context"
	"net/http"
	"net/http/pprof"
)

const (
	IndexPath = "/debug/pprof/"

	busyBody = "another profile is running"
)

func newHandler() *oneAtATime {
	routes := http.NewServeMux()
	routes.HandleFunc("GET "+IndexPath, pprof.Index)
	routes.HandleFunc("GET "+IndexPath+"profile", pprof.Profile)
	routes.HandleFunc("GET "+IndexPath+"trace", pprof.Trace)
	return &oneAtATime{
		running: make(chan struct{}, 1),
		next:    routes,
	}
}

type oneAtATime struct {
	running chan struct{}
	next    http.Handler
}

func (o *oneAtATime) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	select {
	case o.running <- struct{}{}:
		defer o.release()
		o.next.ServeHTTP(writer, request)
	default:
		http.Error(writer, busyBody, http.StatusServiceUnavailable)
	}
}

func (o *oneAtATime) release() {
	<-o.running
}

func (o *oneAtATime) close(ctx context.Context) error {
	select {
	case o.running <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
