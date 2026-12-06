package apiunit

import (
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/trace"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
)

type Graph struct {
	Service *graphservice.Handler
	Ready   func() bool
	Clock   rolestack.Clock
}

func GraphLayer(config *Config, graph *Graph) rolestack.Layer {
	return Layer(config, WithProbes(graph.Ready, graphRoutes(config, graph)))
}

func graphRoutes(config *Config, graph *Graph) MuxRoutes {
	return func(tracer trace.TracerProvider) (*http.ServeMux, error) {
		options := connectapi.DefaultOptions(config.Logger, graph.Clock)
		options.TracerProvider = tracer
		options.ResponseBudget = config.ResponseBudget
		mux, err := connectapi.NewMux(graph.Service, &options)
		if err != nil {
			return nil, fmt.Errorf("build api: %w", err)
		}
		return mux, nil
	}
}
