package partition

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	recoveryDiscard   = "discard"
	recoveryNone      = "none"
	recoverySeparator = ":"
	firstSeqSeparator = "@"
	recoveryParts     = 3
	decimalBase       = 10
	sequenceBits      = 64

	adviceNewerImage  = "start the newer image that wrote the checkpoint"
	adviceRaiseLimits = "put the graph limits back to their values of the last good start"
	adviceSettings    = "put "
	settingExact      = "%s back to %s"
	settingAtLeast    = "%s back to at least %s"
	settingSeparator  = " and "
	keepThenDiscard   = "%s, the saved graph is kept; only to start with an empty graph set %s"
)

var (
	errRecoveryShape      = errors.New("must be discard:<partition>:<checkpoint> or discard:<partition>:none@<first_seq>")
	errRecoveryPartition  = errors.New("names another partition")
	errRecoveryCheckpoint = errors.New("checkpoint must be the id of its object, 26 base32 or 22 base62 characters")
)

func (cfg *Options) ParseRecovery(raw string) (*processing.DiscardTarget, error) {
	target, err := parseRecovery(raw, cfg.Partition)
	if err != nil {
		return nil, fielderr.Refused(err)
	}
	return target, nil
}

func parseRecovery(raw string, partition uint16) (*processing.DiscardTarget, error) {
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, recoverySeparator)
	if len(parts) != recoveryParts || parts[0] != recoveryDiscard {
		return nil, errRecoveryShape
	}
	if parts[1] != natsjs.PartitionLabel(partition) {
		return nil, fmt.Errorf("%s %w", parts[1], errRecoveryPartition)
	}
	return recoveredTarget(partition, parts[2])
}

func recoveredTarget(partition uint16, name string) (*processing.DiscardTarget, error) {
	first, empty := strings.CutPrefix(name, recoveryNone+firstSeqSeparator)
	if empty {
		sequence, err := strconv.ParseUint(first, decimalBase, sequenceBits)
		if err != nil {
			return nil, fmt.Errorf("first_seq %q: %w", first, errRecoveryShape)
		}
		return &processing.DiscardTarget{
			Partition: partition,
			FirstSeq:  sequence,
		}, nil
	}
	if !checkpoint.ValidName(name) {
		return nil, errRecoveryCheckpoint
	}
	return &processing.DiscardTarget{
		Partition:  partition,
		Checkpoint: name,
	}, nil
}

func formatRecovery(target processing.DiscardTarget) string {
	return recoveryDiscard + recoverySeparator + natsjs.PartitionLabel(target.Partition) + recoverySeparator +
		recoveredCheckpoint(target)
}

func recoveredCheckpoint(target processing.DiscardTarget) string {
	if target.Checkpoint != "" {
		return target.Checkpoint
	}
	return recoveryNone + firstSeqSeparator + strconv.FormatUint(target.FirstSeq, decimalBase)
}

func (cfg *Options) recoveryHint(target *processing.DiscardTarget, cause error) string {
	if target == nil {
		return ""
	}
	discard := cfg.RecoveryEnv + "=" + formatRecovery(*target)
	keep := cfg.adviceToKeep(cause)
	if keep == "" {
		return discard
	}
	return fmt.Sprintf(keepThenDiscard, keep, discard)
}

func (cfg *Options) adviceToKeep(cause error) string {
	if refusal, found := errors.AsType[*topology.LimitsError](cause); found {
		return cfg.settingsBack(refusal.Changes)
	}
	if errors.Is(cause, topology.ErrCheckpointNewer) {
		return adviceNewerImage
	}
	if errors.Is(cause, processing.ErrCheckpointAboveLimits) {
		return adviceRaiseLimits
	}
	return ""
}

func (cfg *Options) settingsBack(changes []topology.LimitChange) string {
	settings := make([]string, 0, len(changes))
	for _, change := range changes {
		settings = append(settings, cfg.settingBack(change))
	}
	return adviceSettings + strings.Join(settings, settingSeparator)
}

func (cfg *Options) settingBack(change topology.LimitChange) string {
	name := cmp.Or(cfg.SettingEnv[change.Field], string(change.Field))
	if change.Exact {
		return fmt.Sprintf(settingExact, name, change.Saved)
	}
	return fmt.Sprintf(settingAtLeast, name, change.Saved)
}
