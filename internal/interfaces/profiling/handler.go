package profiling

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/pprof"
	"strconv"
)

const (
	IndexPath = "/debug/pprof/"

	busyBody = "another profile is running"

	secondsParameter = "seconds"
	maxSeconds       = 300
)

var (
	errBody         = errors.New("a profile is asked for without a request body")
	errSeconds      = errors.New("must be a number above 0 and at most")
	errStillRunning = errors.New("a profile is still running")
)

func newHandler(clock timeSource) *oneAtATime {
	routes := http.NewServeMux()
	routes.HandleFunc("GET "+IndexPath, pprof.Index)
	routes.HandleFunc("GET "+IndexPath+"profile", pprof.Profile)
	routes.Handle("GET "+IndexPath+"trace", &tracer{
		clock:  clock,
		record: pprof.Trace,
	})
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
	if err := refusal(request); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	select {
	case o.running <- struct{}{}:
		defer o.release()
		o.next.ServeHTTP(writer, request)
	default:
		http.Error(writer, busyBody, http.StatusServiceUnavailable)
	}
}

func refusal(request *http.Request) error {
	if request.ContentLength != 0 {
		return errBody
	}
	if asked := request.URL.Query().Get(secondsParameter); asked != "" {
		return secondsRefusal(asked)
	}
	return nil
}

func secondsRefusal(asked string) error {
	seconds, err := strconv.ParseFloat(asked, 64)
	if inRange := seconds > 0 && seconds <= maxSeconds; err != nil || !inRange {
		return fmt.Errorf("%s %w %d", secondsParameter, errSeconds, maxSeconds)
	}
	return nil
}

func (o *oneAtATime) release() {
	<-o.running
}

func (o *oneAtATime) close(ctx context.Context) error {
	select {
	case o.running <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", errStillRunning, ctx.Err())
	}
}
