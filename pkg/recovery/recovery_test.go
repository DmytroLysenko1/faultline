package recovery_test

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/recovery"
)

const secretValue = "secret-token-value"

var errUntouched = errors.New("returned before any panic")

type secretPanic struct {
	Value string
}

func caught(work func() error) (err error) {
	defer recovery.Catch(&err)
	return work()
}

type caughtPanic struct {
	Type          string
	StackNotEmpty bool
	StackInCaller bool
	HoldsValue    bool
}

func TestCatchKeepsTheTypeAndTheStackOfAPanic(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{
			name:  "a string",
			value: secretValue,
			want:  "string",
		},
		{
			name:  "an error",
			value: errors.New(secretValue),
			want:  "*errors.errorString",
		},
		{
			name: "a struct",
			value: secretPanic{
				Value: secretValue,
			},
			want: "recovery_test.secretPanic",
		},
		{
			name:  "nil",
			value: nil,
			want:  "*runtime.PanicNilError",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := caught(func() error {
				panic(tt.value)
			})
			panicked, found := errors.AsType[*recovery.PanicError](err)
			if !found {
				t.Fatalf("err = %v, want a *recovery.PanicError", err)
			}
			want := caughtPanic{
				Type:          tt.want,
				StackNotEmpty: true,
				StackInCaller: true,
			}
			got := caughtPanic{
				Type:          panicked.Type,
				StackNotEmpty: len(panicked.Stack) > 0,
				StackInCaller: strings.Contains(string(panicked.Stack), "recovery_test.caught"),
				HoldsValue:    strings.Contains(panicked.Error()+string(panicked.Stack), secretValue),
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("caught panic (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCatchLeavesAnErrorAloneWithoutAPanic(t *testing.T) {
	tests := []struct {
		name string
		work func() error
		want error
	}{
		{
			name: "an error",
			work: func() error {
				return errUntouched
			},
			want: errUntouched,
		},
		{
			name: "no error",
			work: func() error {
				return nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := caught(tt.work); !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func recoveredFrom(value any) (caught *recovery.PanicError) {
	defer func() {
		caught = recovery.Recovered(recover())
	}()
	panic(value)
}

func TestRecoveredKeepsTheTypeAndTheStackWithoutTheValue(t *testing.T) {
	caught := recoveredFrom(secretPanic{
		Value: secretValue,
	})
	want := caughtPanic{
		Type:          "recovery_test.secretPanic",
		StackNotEmpty: true,
		StackInCaller: true,
	}
	got := caughtPanic{
		Type:          caught.Type,
		StackNotEmpty: len(caught.Stack) > 0,
		StackInCaller: strings.Contains(string(caught.Stack), "recovery_test.recoveredFrom"),
		HoldsValue:    strings.Contains(caught.Error()+string(caught.Stack), secretValue),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("recovered panic (-want +got):\n%s", diff)
	}
}

func TestIsAbortMatchesOnlyTheAbortHandlerError(t *testing.T) {
	tests := []struct {
		name      string
		recovered any
		want      bool
	}{
		{
			name:      "the abort error",
			recovered: http.ErrAbortHandler,
			want:      true,
		},
		{
			name:      "a wrapped abort error",
			recovered: fmt.Errorf("respond: %w", http.ErrAbortHandler),
			want:      true,
		},
		{
			name:      "another error",
			recovered: errUntouched,
		},
		{
			name:      "the abort text as a string",
			recovered: http.ErrAbortHandler.Error(),
		},
		{
			name: "nil",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := recovery.IsAbort(tt.recovered); got != tt.want {
				t.Errorf("IsAbort(%v) = %t, want %t", tt.recovered, got, tt.want)
			}
		})
	}
}
