package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

func TestEveryStorageErrorMappedToNotFoundIsReported(t *testing.T) {
	runTable(t, []tooltest.Case{
		{
			Name: "a not-found sentinel or type returned for any call error fails, a discriminated one passes",
			Args: tooltest.Args{
				Arguments: []string{notFoundCorpus},
			},
			Want: tooltest.Want{
				Exit: 1,
				Stdout: unlisted(
					"storage-error-as-notfound store/store.go Repository.EveryErrorIsAMissingType",
					"storage-error-as-notfound store/store.go Repository.EveryErrorIsMissing",
					"storage-error-as-notfound store/store.go Repository.EveryErrorIsMissingWrapped",
				),
			},
		},
	})
}
