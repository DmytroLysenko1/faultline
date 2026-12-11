package caller

import "example.com/faultline/owner"

type Options struct {
	Topology owner.Topology
}

func (o *Options) Prepare() error {
	return o.Topology.Validate()
}
