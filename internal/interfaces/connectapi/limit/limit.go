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
	Unserved *Unserved
}

func New(next http.Handler, maxConcurrent int64, unserved *Unserved) *Handler {
	return &Handler{
		Next:     next,
		Slots:    semaphore.NewWeighted(maxConcurrent),
		Errors:   connect.NewErrorWriter(),
		Unserved: unserved,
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
	refusal := h.Unserved.Refuse(request.Context(), ReasonSlots, request.URL.Path, ErrTooManyRequests)
	if err := h.Errors.Write(response, request, refusal); err != nil {
		h.Unserved.RefusalNotWritten(request.Context(), request.URL.Path, err)
	}
}
