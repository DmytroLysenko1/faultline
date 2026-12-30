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
	refusals, refusalsErr := limit.NewRefusals(config.Clock, config.Logger)
	layer, layerErr := Layer(config, WithProbes(graph.Ready, graphRoutes(graph, refusals)))
	if err := errors.Join(budgetErr, refusalsErr, layerErr); err != nil {
		return rolestack.Layer{}, err
	}
	responses := graph.responses(config.ResponseBudget)
	layer.Contributions = func() []membudget.Contribution {
		return responses
	}
	layer.StatsGroups = func(context.Context) []slog.Attr {
		return []slog.Attr{refusedGroup(refusals.Stats())}
	}
	return layer, nil
}

func refusedGroup(stats limit.Stats) slog.Attr {
	refused := make([]any, 0, len(stats.Refused))
	for reason := range limit.ReasonCount {
		refused = append(refused, slog.Uint64(reason.String(), stats.Refused[reason]))
	}
	return slog.Group(Component, slog.Group("refused", refused...))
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

func graphRoutes(graph *Graph, refusals *limit.Refusals) MuxRoutes {
	return func(options *connectapi.Options) (*http.ServeMux, error) {
		options.Refusals = refusals
		mux, err := connectapi.NewMux(graph.Service, options)
		if err != nil {
			return nil, fmt.Errorf("build api: %w", err)
		}
		return mux, nil
	}
}
