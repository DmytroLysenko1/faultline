package main

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/google/go-cmp/cmp"
)

type idleOutcome struct {
	ExitedBeforeTheSignal bool
	Exit                  int
}

func TestIdleExitsZeroOnlyAfterTheSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		signalled, signal := context.WithCancel(t.Context())
		notify := func(context.Context) (context.Context, context.CancelFunc) {
			return signalled, signal
		}
		exits := make(chan int, 1)
		go func() {
			exits <- idleCommand(&process{
				Notify: notify,
			})
		}()

		synctest.Wait()
		got := idleOutcome{
			ExitedBeforeTheSignal: len(exits) > 0,
		}
		signal()
		got.Exit = <-exits

		want := idleOutcome{
			Exit: exitOK,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("idle (-want +got):\n%s", diff)
		}
	})
}

func TestIdleTakesNoArguments(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{
			name: "idle alone",
			args: []string{"idle"},
			want: true,
		},
		{
			name: "idle with an argument",
			args: []string{"idle", "60"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, got := commandOf(tt.args)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("commandOf(%q) found (-want +got):\n%s", tt.args, diff)
			}
		})
	}
}
