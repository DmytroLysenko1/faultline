package main

import (
	"os"
	"runtime/debug"

	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

func main() {
	os.Exit(realMain(osProcess()))
}

func osProcess() *process {
	return &process{
		Args:           os.Args[1:],
		Lookup:         os.LookupEnv,
		ReadBuild:      debug.ReadBuildInfo,
		ReadCgroup:     membudget.ReadCgroupMemoryMax,
		SetMemoryLimit: debug.SetMemoryLimit,
		Stdout:         os.Stdout,
		Stderr:         os.Stderr,
		Hostname:       os.Hostname,
		Notify:         signalNotify,
	}
}
