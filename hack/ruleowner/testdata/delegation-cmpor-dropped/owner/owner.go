package owner

import "errors"

var ErrEmpty = errors.New("empty tenant")

type Topology struct {
	Partitions int
}

func (t Topology) Validate() error {
	if t.Partitions < 1 {
		return ErrEmpty
	}
	return nil
}

func ValidateTenant(tenant string) error {
	if tenant == "" {
		return ErrEmpty
	}
	return nil
}

func Use(t Topology, tenant string) error {
	return errors.Join(t.Validate(), ValidateTenant(tenant))
}
