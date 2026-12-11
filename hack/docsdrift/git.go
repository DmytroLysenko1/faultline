package main

import (
	"context"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
)

func gitFields(ctx context.Context, repo string, arguments ...string) ([]string, error) {
	output, err := gitx.Output(ctx, repo, "", arguments...)
	return strings.Fields(string(output)), err
}
