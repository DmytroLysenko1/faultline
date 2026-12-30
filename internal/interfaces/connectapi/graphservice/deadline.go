package graphservice

import (
	"context"
	"errors"
	"io"
	"os"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
)

type awaitedBody struct {
	io.ReadCloser
	held *reservation
}

func (b *awaitedBody) Read(into []byte) (int, error) {
	read, err := b.ReadCloser.Read(into)
	b.held.checkDeadline(b.held.request.Context(), limit.StageBody, err)
	return read, err
}

func CountDeadlines(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, request connect.AnyRequest) (connect.AnyResponse, error) {
		response, err := next(ctx, request)
		if held, admitted := ctx.Value(reservationKey{}).(*reservation); admitted {
			held.checkDeadline(ctx, limit.StageGraph, err)
		}
		return response, err
	}
}

func (r *reservation) checkDeadline(ctx context.Context, stage limit.Stage, err error) {
	if r.overdue || !missedDeadline(err) {
		return
	}
	r.overdue = true
	r.unserved.DeadlineExceeded(ctx, stage, r.request.URL.Path)
}

func missedDeadline(err error) bool {
	return errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
}
