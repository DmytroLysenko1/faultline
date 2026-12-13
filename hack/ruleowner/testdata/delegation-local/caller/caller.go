package caller

import "example.com/faultline/owner"

type Options struct {
	Partitions int
}

func (o *Options) Validate() error {
	built := owner.Topology{Partitions: o.Partitions}
	return built.Validate()
}
