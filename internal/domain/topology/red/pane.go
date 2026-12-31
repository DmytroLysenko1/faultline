package red

import (
	"fmt"

	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type PaneKind = stream.PaneKind

const (
	PaneEarly  = stream.PaneEarly
	PaneOnTime = stream.PaneOnTime
	PaneLate   = stream.PaneLate
)

func requireKnown(kind PaneKind) {
	if kind < PaneEarly || kind > PaneLate {
		panic(fmt.Sprintf("red: unknown pane kind %d", kind))
	}
}
