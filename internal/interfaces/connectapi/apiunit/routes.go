package apiunit

import (
	"net/http"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
)

const (
	healthPattern = "GET " + connectapi.HealthPath
	readyPattern  = "GET " + connectapi.ReadyPath
)

type MuxRoutes func(options *connectapi.Options) (*http.ServeMux, error)

type alive struct{}

func (alive) Ready() bool {
	return true
}

type readyFunc func() bool

func (f readyFunc) Ready() bool {
	return f()
}

func WithProbes(ready func() bool, build MuxRoutes) Routes {
	return func(options *connectapi.Options) (http.Handler, error) {
		mux, err := build(options)
		if err != nil {
			return nil, err
		}
		mux.Handle(healthPattern, connectapi.Health(alive{}))
		mux.Handle(readyPattern, connectapi.Health(readyFunc(ready)))
		return mux, nil
	}
}

func NoRoutes(*connectapi.Options) (*http.ServeMux, error) {
	return http.NewServeMux(), nil
}
