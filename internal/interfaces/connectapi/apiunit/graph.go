package apiunit

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const contributionResponses = "api responses"

type Graph struct {
	Service  *graphservice.Handler
	Ready    func() bool
	MaxNodes int
	MaxEdges int
}

func GraphLayer(config *Config, graph *Graph) (rolestack.Layer, error) {
	budgetErr := graphservice.ValidateResponseBudget(config.ResponseBudget, graph.MaxNodes, graph.MaxEdges)
	layer, layerErr := Layer(config, WithProbes(graph.Ready, graphRoutes(graph)))
	if err := errors.Join(budgetErr, layerErr); err != nil {
		return rolestack.Layer{}, err
	}
	responses := graph.responses(config.ResponseBudget)
	layer.Contributions = func() []membudget.Contribution {
		return responses
	}
	return layer, nil
}

func (g *Graph) responses(budget int64) []membudget.Contribution {
	return []membudget.Contribution{
		{
			Name:  contributionResponses,
			Bytes: budget,
			Remedies: []membudget.Remedy{
				membudget.LowerTo(graphservice.FieldResponseBudget, membudget.Share{
					Bytes: budget,
					Least: graphservice.LeastResponseBudget(g.MaxNodes, g.MaxEdges),
				}),
			},
		},
	}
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
