package checkpoint

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const (
	headerWindows    = "Checkpoint-Windows"
	windowsSeparator = ","
	nanosBits        = 63
	instantsInPair   = 2
)

func continuityText(kept *topology.Continuity) string {
	fields := []string{instantText(kept.Since), instantText(kept.Heard)}
	for _, pause := range kept.Pauses {
		fields = append(fields, instantText(pause.From), instantText(pause.Until))
	}
	return strings.Join(fields, windowsSeparator)
}

func instantText(at time.Time) string {
	return strconv.FormatUint(unixNanos(at), decimal)
}

func continuityOf(raw string) (topology.Continuity, error) {
	fields := strings.Split(raw, windowsSeparator)
	instants := make([]time.Time, len(fields))
	for i, field := range fields {
		nanos, err := strconv.ParseUint(field, decimal, nanosBits)
		if err != nil {
			return topology.Continuity{}, fmt.Errorf("%w: %w: %s: %w", errCorrupt, errBadHeader, headerWindows, err)
		}
		instants[i] = unixTime(nanos)
	}
	kept, ordered := continuityIn(instants)
	if !ordered || continuityText(&kept) != raw {
		return topology.Continuity{}, fmt.Errorf("%w: %w: %s %q", errCorrupt, errBadHeader, headerWindows, raw)
	}
	return kept, nil
}

func continuityIn(instants []time.Time) (topology.Continuity, bool) {
	if len(instants)%instantsInPair != 0 {
		return topology.Continuity{}, false
	}
	kept := topology.Continuity{
		Since: instants[0],
		Heard: instants[1],
	}
	if !kept.Known() || kept.Heard.Before(kept.Since) {
		return topology.Continuity{}, false
	}
	for pair := range slices.Chunk(instants[instantsInPair:], instantsInPair) {
		pause := topology.Pause{
			From:  pair[0],
			Until: pair[1],
		}
		if !pause.From.Before(pause.Until) || pause.Until.After(kept.Heard) {
			return topology.Continuity{}, false
		}
		kept.Pauses = append(kept.Pauses, pause)
	}
	return kept, true
}
