package provision

import (
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

const (
	settingBreak = " or "
	roomHint     = "the streams need %s when one server holds them all (%s), next to everything else reserved there: " +
		"raise max_file_store of every NATS server or lower %s; NATS takes a lower limit only while max_file_store " +
		"covers what is reserved, and a storage limit of the account counts every copy"
)

func withoutRoom(seen *rolestack.Observed) bool {
	return natsjs.Full(seen.Err)
}

func withoutRoomOutcome(config *Config) func(*rolestack.Observed) rolestack.Outcome {
	return func(*rolestack.Observed) rolestack.Outcome {
		limits := streamLimits(config)
		enough := (membudget.Total(limits)/size.MiB + 1) * size.MiB
		return rolestack.Outcome{
			Code: rolestack.ExitConfig,
			Hint: fmt.Sprintf(roomHint, membudget.InMiB(enough), membudget.Breakdown(limits),
				strings.Join(config.SizeEnvs, settingBreak)),
		}
	}
}

func streamLimits(config *Config) []membudget.Contribution {
	streams := config.Topology.StreamConfigs()
	for partition := range config.Topology.Partitions {
		streams = append(streams, checkpoint.StreamConfigs(partitionCheckpoint(config.Checkpoint, uint16(partition)))...)
	}
	return limited(streams)
}

func limited(streams []jetstream.StreamConfig) []membudget.Contribution {
	var limits []membudget.Contribution
	for i := range streams {
		if streams[i].MaxBytes > 0 {
			limits = append(limits, membudget.Contribution{
				Name:  streams[i].Name,
				Bytes: streams[i].MaxBytes,
			})
		}
	}
	return limits
}
