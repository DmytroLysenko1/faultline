package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

func TestAnErrorLoggedAndReturnedIsReportedOncePerFunction(t *testing.T) {
	logsAndReturns := "error-logged-and-returned store/store.go Store.LogsAndReturns"
	runTable(t, []tooltest.Case{
		{
			Name: "slog Error or Warn of an error that the next return carries fails",
			Args: tooltest.Args{
				Arguments: []string{loggedCorpus},
			},
			Want: tooltest.Want{
				Exit: 1,
				Stdout: unlisted(
					logsAndReturns,
					"error-logged-and-returned store/store.go Store.LogsAndReturnsBuiltLater",
					"error-logged-and-returned store/store.go Store.LogsWrappedAndReturnsIt",
				),
			},
		},
		{
			Name: "allowed findings pass and the rest still fail",
			Args: tooltest.Args{
				Allow: logsAndReturns + " 1 — reason\n" +
					"error-logged-and-returned store/store.go Store.LogsAndReturnsBuiltLater 1 — reason\n",
				Arguments: []string{loggedCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: unlisted("error-logged-and-returned store/store.go Store.LogsWrappedAndReturnsIt"),
			},
		},
	})
}
