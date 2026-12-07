package rolestack

import "github.com/DmytroLysenko1/faultline/pkg/membudget"

const EventMemoryLimit = "config.memory_limit"

func (s *Stack) EnforceMemory(process membudget.Process, policy membudget.Policy) error {
	memory, err := membudget.Enforce(process, policy, s.Contributions())
	if err != nil {
		return err
	}
	s.Logger.Info(EventMemoryLimit, "bytes", memory.Bytes, "source", memory.Source)
	return nil
}
