package ctxtime_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

var errComponentFailed = errors.New("component failed")

func TestAStepIsAbandonedOnlyWhenItsComponentDidNotExit(t *testing.T) {
	type exitArgs struct {
		exited bool
		err    error
	}
	tests := []struct {
		name    string
		args    exitArgs
		wantErr error
	}{
		{
			name: "a component that exited cleanly stops the step cleanly",
			args: exitArgs{
				exited: true,
			},
		},
		{
			name: "a component that exited with an error hands the error on",
			args: exitArgs{
				exited: true,
				err:    errComponentFailed,
			},
			wantErr: errComponentFailed,
		},
		{
			name:    "a component that did not exit abandons the step",
			args:    exitArgs{},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a component that did not exit abandons the step whatever error came along",
			args: exitArgs{
				err: errComponentFailed,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ctxtime.Exited(tt.args.exited, tt.args.err)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Exited = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(fmt.Sprint(tt.wantErr), fmt.Sprint(err)); diff != "" {
				t.Errorf("Exited (-want +got):\n%s", diff)
			}
		})
	}
}
