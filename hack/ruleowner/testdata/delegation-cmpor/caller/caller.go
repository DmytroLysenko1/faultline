package caller

import (
	"cmp"
	"errors"

	"example.com/faultline/owner"
)

var ErrServedBound = errors.New("over the served bound")

type Options struct {
	Topology owner.Topology
	Tenant   string
}

func (o *Options) Validate() error {
	return errors.Join(
		cmp.Or(o.Topology.Validate(), o.checkServed()),
		owner.ValidateTenant(o.Tenant),
	)
}

func (o *Options) checkCarried() error {
	topology := cmp.Or(o.Topology.Validate(), o.checkServed())
	return errors.Join(topology, owner.ValidateTenant(o.Tenant))
}

func (o *Options) checkServed() error {
	if o.Topology.Partitions > 64 {
		return ErrServedBound
	}
	return o.checkCarried()
}
