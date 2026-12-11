package caller

import (
	"errors"

	"example.com/faultline/owner"
)

var ErrInvalidOptions = errors.New("invalid options")

type Options struct {
	Topology owner.Topology
}

func (o *Options) Validate() error {
	if err := o.Topology.Validate(); err != nil {
		return ErrInvalidOptions
	}
	return nil
}
