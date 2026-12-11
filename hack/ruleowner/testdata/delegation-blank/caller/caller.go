package caller

import (
	"fmt"

	"example.com/faultline/owner"
)

type Options struct {
	Topology owner.Topology
}

func (o *Options) Validate() error {
	err := o.Topology.Validate()
	return fmt.Errorf("checked %v", err)
}
