package main

import (
	"runtime/debug"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestTheProgramHandsItsBuildInformationToTheCommands(t *testing.T) {
	want, known := debug.ReadBuildInfo()
	if !known {
		t.Fatal("the test program carries no build information")
	}
	got, _ := osProcess().ReadBuild()
	difftest.Assert(t, "build information", want, got)
}
