package porttest_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

func TestAConnectNobodyAcceptsEnds(t *testing.T) {
	tests := []struct {
		name    string
		args    func(listener *porttest.PipeListener, cancel context.CancelFunc) error
		wantErr error
	}{
		{
			name: "the listener closes",
			args: func(listener *porttest.PipeListener, _ context.CancelFunc) error {
				return listener.Close()
			},
			wantErr: net.ErrClosed,
		},
		{
			name: "the caller gives up",
			args: func(_ *porttest.PipeListener, cancel context.CancelFunc) error {
				cancel()
				return nil
			},
			wantErr: context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				listener := porttest.NewPipeListener()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ended := make(chan error, 1)
				go func() {
					_, err := listener.Connect(ctx)
					ended <- err
				}()
				synctest.Wait()
				if err := tt.args(listener, cancel); err != nil {
					t.Fatalf("end the connect: %v", err)
				}
				if err := <-ended; !errors.Is(err, tt.wantErr) {
					t.Errorf("Connect = %v, want %v", err, tt.wantErr)
				}
			})
		})
	}
}

func TestAClosedPipeListenerStaysClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener := porttest.NewPipeListener()
		if err := errors.Join(listener.Close(), listener.Close()); err != nil {
			t.Fatalf("close twice: %v", err)
		}
		if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept = %v, want %v", err, net.ErrClosed)
		}
	})
}
