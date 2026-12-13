package main

import (
	"os"

	"example.com/faultline/owner"
)

type options struct {
	Topology owner.Topology
}

func (o *options) validate() error {
	return o.Topology.Validate()
}

func main() {
	opts := options{Topology: owner.Topology{Partitions: 1}}
	if err := opts.validate(); err != nil {
		os.Exit(1)
	}
}
