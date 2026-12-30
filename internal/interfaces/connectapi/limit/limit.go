package limit

import (
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"golang.org/x/sync/semaphore"
)

const slotsPerRequest = 1

var ErrTooManyRequests = errors.New("too many concurrent requests")

type Handler struct {
	Next     http.Handler
	Slots    *semaphore.Weighted
	Errors   *connect.ErrorWriter
	Refusals *Refusals
}

func New(next http.Handler, maxConcurrent int64, refusals *Refusals) *Handler {
	return &Handler{
		Next:     next,
		Slots:    semaphore.NewWeighted(maxConcurrent),
		Errors:   connect.NewErrorWriter(),
		Refusals: refusals,
	}
}

func (h *Handler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if !h.Slots.TryAcquire(slotsPerRequest) {
		h.reject(response, request)
		return
	}
	defer h.Slots.Release(slotsPerRequest)
	h.Next.ServeHTTP(response, request)
}

func (h *Handler) reject(response http.ResponseWriter, request *http.Request) {
	refusal := h.Refusals.Refuse(request.Context(), ReasonSlots, request.URL.Path, ErrTooManyRequests)
	if err := h.Errors.Write(response, request, refusal); err != nil {
		h.Refusals.WriteFailed(request.Context(), request.URL.Path, err)
	}
}
