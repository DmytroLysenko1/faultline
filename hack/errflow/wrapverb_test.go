package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

func TestAWrapThatLosesWhatACallerChecksIsReported(t *testing.T) {
	runTable(t, []tooltest.Case{
		{
			Name: "a %v, %s or Error() text of an error a caller checks with errors.Is or AsType fails",
			Args: tooltest.Args{
				Arguments: []string{wrapVerbCorpus},
			},
			Want: tooltest.Want{
				Exit: 1,
				Stdout: unlisted(
					"wrap-verb-breaks-errors-is store/store.go Store.CopiesText",
					"wrap-verb-breaks-errors-is store/store.go Store.LosesTheType",
					"wrap-verb-breaks-errors-is store/store.go Store.PrintsBehindAPort",
					"wrap-verb-breaks-errors-is store/store.go Store.PrintsWithV",
				),
			},
		},
	})
}
