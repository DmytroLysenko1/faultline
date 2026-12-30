package apiunit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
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
	unserved, unservedErr := limit.NewUnserved(config.Clock, config.Logger)
	layer, layerErr := Layer(config, WithProbes(graph.Ready, graphRoutes(graph, unserved)))
	if err := errors.Join(budgetErr, unservedErr, layerErr); err != nil {
		return rolestack.Layer{}, err
	}
	responses := graph.responses(config.ResponseBudget)
	layer.Contributions = func() []membudget.Contribution {
		return responses
	}
	layer.StatsGroups = func(context.Context) []slog.Attr {
		return []slog.Attr{slog.Group(Component, append(unserved.Stats().Groups(), graph.Service.FailureGroup())...)}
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

func graphRoutes(graph *Graph, unserved *limit.Unserved) MuxRoutes {
	return func(options *connectapi.Options) (*http.ServeMux, error) {
		options.Unserved = unserved
		mux, err := connectapi.NewMux(graph.Service, options)
		if err != nil {
			return nil, fmt.Errorf("build api: %w", err)
		}
		return mux, nil
	}
}
