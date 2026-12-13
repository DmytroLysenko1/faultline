package caller

import (
	"cmp"
	"errors"

	"example.com/faultline/owner"
)

var ErrInvalidOptions = errors.New("invalid options")

type Options struct {
	Topology owner.Topology
}

func (o *Options) Validate() error {
	topology := cmp.Or(o.Topology.Validate(), o.checkServed())
	if topology != nil {
		return ErrInvalidOptions
	}
	return nil
}

func (o *Options) checkServed() error {
	return nil
}
