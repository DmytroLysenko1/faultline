package cliusage_test

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/cliusage"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestAUsageRefusalReadsAsItsTextAndMatchesTheSameText(t *testing.T) {
	const usage = "usage: tool <action>"

	refusal := cliusage.Refused(usage)

	difftest.Assert(t, "line, same text, other text, config mark", []any{
		[]string{usage},
		true,
		false,
		true,
	}, []any{
		fielderrtest.Render(refusal),
		errors.Is(refusal, cliusage.Error(usage)),
		errors.Is(refusal, cliusage.Error(usage+" ")),
		errors.Is(refusal, fielderr.ErrConfig),
	})
}
