package graphservice

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"golang.org/x/sync/semaphore"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
)

var (
	ErrBusy          = errors.New("graph responses fill the response budget")
	ErrTooLarge      = errors.New("graph response is larger than the whole response budget")
	ErrNotAdmitted   = errors.New("graph handler runs without admission")
	ErrInvalidBudget = errors.New("invalid api response budget")
)

type Admission struct {
	Budget   *semaphore.Weighted
	Capacity int64
	Unserved *limit.Unserved
	Next     http.Handler
}

func NewAdmission(budget int64, unserved *limit.Unserved, next http.Handler) (*Admission, error) {
	if budget < 1 {
		return nil, fmt.Errorf("%w: %d bytes", ErrInvalidBudget, budget)
	}
	return &Admission{
		Budget:   semaphore.NewWeighted(budget),
		Capacity: budget,
		Unserved: unserved,
		Next:     next,
	}, nil
}

func (a *Admission) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	held := &reservation{
		budget:   a.Budget,
		capacity: a.Capacity,
		unserved: a.Unserved,
		request:  request,
	}
	defer held.release()
	held.body = awaitedBody{
		ReadCloser: request.Body,
		held:       held,
	}
	admitted := request.WithContext(context.WithValue(request.Context(), reservationKey{}, held))
	admitted.Body = &held.body
	a.Next.ServeHTTP(&shrinkingWriter{
		ResponseWriter: response,
		held:           held,
	}, admitted)
}

func reserve(ctx context.Context, nodes, edges int) error {
	held, admitted := ctx.Value(reservationKey{}).(*reservation)
	if !admitted {
		return ErrNotAdmitted
	}
	weight := ResponseWeight(nodes, edges)
	if weight > held.capacity {
		return fmt.Errorf("%w: %d bytes, budget %d", ErrTooLarge, weight, held.capacity)
	}
	if !held.budget.TryAcquire(weight) {
		return held.unserved.Refuse(ctx, limit.ReasonResponseBudget, held.request.URL.Path, ErrBusy)
	}
	held.held += weight
	held.nodes, held.edges = nodes, edges
	return nil
}

type reservationKey struct{}

type reservation struct {
	budget   *semaphore.Weighted
	capacity int64
	unserved *limit.Unserved
	request  *http.Request
	body     awaitedBody
	overdue  bool
	held     int64
	nodes    int
	edges    int
}

func (r *reservation) shrink(compressed bool) {
	written := WrittenWeight(r.nodes, r.edges)
	if compressed {
		written += ResponseBytes(r.nodes, r.edges)
	}
	if r.held <= written {
		return
	}
	r.budget.Release(r.held - written)
	r.held = written
}

func (r *reservation) release() {
	r.budget.Release(r.held)
	r.held = 0
}
