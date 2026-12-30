package lease

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/nats-io/nats.go/jetstream"
)

func TestAnExpiredClaimNamesTheHolderOrTheLastFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := newFakeStore(productionTTL)
		held.takeOver([]byte(foreignInstance))
		ctx, cancel := context.WithTimeout(t.Context(), productionLost)
		defer cancel()
		_, err := claim(ctx, held, held.Delete, productionTTL, productionOptions())
		holder, found := errors.AsType[*HeldError](err)
		if !found || holder.Holder != foreignInstance {
			t.Errorf("claim of a held key = %v, want the holder %q", err, foreignInstance)
		}

		silent := newFakeStore(productionTTL)
		silent.steady = noStream
		ctx, cancel = context.WithTimeout(t.Context(), productionLost)
		defer cancel()
		_, err = claim(ctx, silent, silent.Delete, productionTTL, productionOptions())
		if !errors.Is(err, jetstream.ErrNoStreamResponse) {
			t.Errorf("claim against a silent bucket = %v, want its last failure", err)
		}
	})
}

func TestAClaimCutByItsDeadlineKeepsTheFailureBeforeIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore(productionTTL)
		store.failNext(noStream)
		store.failAlways(hang)
		options := productionOptions()
		ctx, cancel := context.WithTimeout(t.Context(), options.RetryEvery+options.AttemptTime/2)
		defer cancel()

		_, err := claim(ctx, store, store.Delete, productionTTL, options)

		if !errors.Is(err, jetstream.ErrNoStreamResponse) {
			t.Errorf("claim cut by its deadline = %v, want the failure of the attempt before", err)
		}
	})
}

func TestAClaimThatFoundItsOwnKeyNamesTheFailureAfterIt(t *testing.T) {
	tests := []struct {
		name    string
		args    func(store *fakeStore)
		wantErr error
	}{
		{
			name: "the retake is refused",
			args: func(store *fakeStore) {
				store.failNext(applyAndHang, answer, noStream)
			},
			wantErr: jetstream.ErrNoStreamResponse,
		},
		{
			name: "the retake gets no answer before the claim ends",
			args: func(store *fakeStore) {
				store.failNext(applyAndHang, answer, hang)
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "the holder cannot be read",
			args: func(store *fakeStore) {
				store.failNext(applyAndHang, answer)
				store.failAlways(noStream)
			},
			wantErr: jetstream.ErrBucketNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := newFakeStore(productionTTL)
				tt.args(store)
				ctx, cancel := context.WithTimeout(t.Context(), productionRetry+justBefore)
				defer cancel()

				_, err := claim(ctx, store, store.Delete, productionTTL, productionOptions())

				if !errors.Is(err, tt.wantErr) || errors.Is(err, jetstream.ErrKeyExists) {
					t.Errorf("claim = %v, want %v and not that the key exists", err, tt.wantErr)
				}
			})
		})
	}
}
