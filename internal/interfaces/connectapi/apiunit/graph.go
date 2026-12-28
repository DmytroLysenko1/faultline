package apiunit

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
)

type Graph struct {
	Service  *graphservice.Handler
	Ready    func() bool
	MaxNodes int
	MaxEdges int
}

func GraphLayer(config *Config, graph *Graph) (rolestack.Layer, error) {
	budgetErr := graphservice.ValidateResponseBudget(config.ResponseBudget, graph.MaxNodes, graph.MaxEdges)
	served := *config
	served.leastResponseBudget = graphservice.LeastResponseBudget(graph.MaxNodes, graph.MaxEdges)
	layer, layerErr := Layer(&served, WithProbes(graph.Ready, graphRoutes(graph)))
	if err := errors.Join(budgetErr, layerErr); err != nil {
		return rolestack.Layer{}, err
	}
	return layer, nil
}

func graphRoutes(graph *Graph) MuxRoutes {
	return func(options *connectapi.Options) (*http.ServeMux, error) {
		mux, err := connectapi.NewMux(graph.Service, options)
		if err != nil {
			return nil, fmt.Errorf("build api: %w", err)
		}
		return mux, nil
	}
}
