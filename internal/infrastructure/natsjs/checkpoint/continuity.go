package checkpoint

import (
	"errors"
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
	nanosDigits      = 19
	instantsInPair   = 2
	mostInstants     = instantsInPair * (1 + topology.MostPauses)
	longestText      = mostInstants*(nanosDigits+len(windowsSeparator)) - len(windowsSeparator)
)

var (
	errOddInstants = errors.New("an odd number of instants")
	errTooLong     = errors.New("longer than any continuity we write")
)

func continuityText(kept *topology.Continuity) string {
	fields := make([]string, 0, instantsInPair*(1+len(kept.Pauses)))
	fields = append(fields, instantText(kept.Since), instantText(kept.Heard))
	for _, pause := range kept.Pauses {
		fields = append(fields, instantText(pause.From), instantText(pause.Until))
	}
	return strings.Join(fields, windowsSeparator)
}

func instantText(at time.Time) string {
	return strconv.FormatUint(unixNanos(at), decimal)
}

func continuityOf(raw string) (topology.Continuity, error) {
	instants, err := instantsIn(raw)
	if err != nil {
		return topology.Continuity{}, fmt.Errorf("%w: %w: %s: %w", errCorrupt, errBadHeader, headerWindows, err)
	}
	kept := continuityFrom(instants)
	if continuityText(&kept) != raw {
		return topology.Continuity{}, fmt.Errorf("%w: %w: %s %q", errCorrupt, errBadHeader, headerWindows, raw)
	}
	return kept, nil
}

func instantsIn(raw string) ([]time.Time, error) {
	if len(raw) > longestText {
		return nil, fmt.Errorf("%w: %d bytes", errTooLong, len(raw))
	}
	fields := strings.Split(raw, windowsSeparator)
	if len(fields)%instantsInPair != 0 {
		return nil, errOddInstants
	}
	instants := make([]time.Time, len(fields))
	for i, field := range fields {
		nanos, err := strconv.ParseUint(field, decimal, nanosBits)
		if err != nil {
			return nil, fmt.Errorf("instant %d: %w", i, err)
		}
		instants[i] = unixTime(nanos)
	}
	return instants, nil
}

func continuityFrom(instants []time.Time) topology.Continuity {
	kept := topology.Continuity{
		Since: instants[0],
		Heard: instants[1],
	}
	for pair := range slices.Chunk(instants[instantsInPair:], instantsInPair) {
		kept.Pauses = append(kept.Pauses, topology.Pause{
			From:  pair[0],
			Until: pair[1],
		})
	}
	return kept
}
