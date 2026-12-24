package call

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
)

type Lost struct {
	Service resource.ServiceRef
	Side    role.Role
	Failed  bool
	Evicted bool
}
