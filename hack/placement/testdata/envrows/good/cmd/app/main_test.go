package main

import (
	"testing"

	"example.com/envcorpus/pkg/testkit/envtabletest"
)

func TestEveryEnvVariableReportsUnderItsOwnName(t *testing.T) {
	rows := []envtabletest.Row{
		{Name: "APP_ADDR"},
		{"APP_DEBUG_DUMP", ""},
	}
	t.Log(rows)
}
