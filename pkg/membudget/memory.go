package membudget

import (
	"bytes"
	"errors"
	"fmt"
	"os"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	memoryLimitOff      = "off"
	cgroupMemoryMaxPath = "/sys/fs/cgroup/memory.max"
	cgroupUnlimited     = "max"
)

type Source string

const (
	SourceEnv     Source = "env"
	SourceCgroup  Source = "cgroup"
	SourceDefault Source = "default"
)

type Requested struct {
	Value string
	Set   bool
}

type Policy struct {
	Default   int64
	PodMemory int64
}

type Setting struct {
	Bytes  int64
	Source Source
}

type memoryCeiling struct {
	Setting   Setting
	Container int64
	Policy    Policy
}

var (
	ErrMemoryLimitOff       = errors.New("GOMEMLIMIT=off disables the memory budget")
	ErrMemoryLimitInvalid   = errors.New("invalid GOMEMLIMIT")
	ErrMemoryLimitContainer = errors.New("GOMEMLIMIT is above the container memory limit")
	ErrPolicyInvalid        = errors.New("memory policy needs a default and a pod memory of at least 1 MiB each")
)

func ReadCgroupMemoryMax() ([]byte, error) {
	return os.ReadFile(cgroupMemoryMaxPath)
}

func (p Policy) valid() bool {
	return p.Default >= size.MiB && p.PodMemory >= size.MiB
}

func memoryLimit(requested Requested, policy Policy, container int64, bounded bool) (Setting, error) {
	if !policy.valid() {
		return Setting{}, ErrPolicyInvalid
	}
	if !requested.Set {
		return policy.derivedLimit(container, bounded), nil
	}
	return requestedLimit(requested.Value, container, bounded)
}

func requestedLimit(raw string, container int64, bounded bool) (Setting, error) {
	limit, err := parseMemoryLimit(raw)
	if err != nil {
		return Setting{}, fielderr.Refused(err)
	}
	if bounded && limit > container {
		above := fmt.Errorf("%w: %s > %s", ErrMemoryLimitContainer, size.Format(limit), size.Format(container))
		return Setting{}, fielderr.Refused(above)
	}
	return Setting{
		Bytes:  limit,
		Source: SourceEnv,
	}, nil
}

func (p Policy) derivedLimit(container int64, bounded bool) Setting {
	if bounded {
		return Setting{
			Bytes:  container / (p.PodMemory / size.MiB) * (p.Default / size.MiB),
			Source: SourceCgroup,
		}
	}
	return Setting{
		Bytes:  p.Default,
		Source: SourceDefault,
	}
}

func (p Policy) containerDeriving(limit int64) int64 {
	return ceilDiv(limit, p.Default/size.MiB) * (p.PodMemory / size.MiB)
}

func parseMemoryLimit(raw string) (int64, error) {
	if raw == memoryLimitOff {
		return 0, ErrMemoryLimitOff
	}
	if limit, err := size.ParseUnsigned(raw); err == nil {
		return limit, nil
	}
	limit, err := size.Parse(raw, size.RuntimeUnits())
	if err != nil {
		return 0, fmt.Errorf("%w %q: %w", ErrMemoryLimitInvalid, raw, err)
	}
	return limit, nil
}

func containerLimit(readCgroup func() ([]byte, error)) (int64, bool) {
	content, err := readCgroup()
	if err != nil {
		return 0, false
	}
	value := string(bytes.TrimSpace(content))
	if value == cgroupUnlimited {
		return 0, false
	}
	limit, err := size.ParseUnsigned(value)
	if err != nil || limit == 0 {
		return 0, false
	}
	return limit, true
}
