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

func (l Lost) CallerUnknown() bool {
	return l.Side == role.Callee
}

func (l Lost) FailedCall() bool {
	return l.Failed && !l.CallerUnknown()
}

func (l Lost) Unanswered() bool {
	return !l.CallerUnknown() && !l.Evicted
}
