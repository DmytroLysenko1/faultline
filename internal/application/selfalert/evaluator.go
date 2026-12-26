package selfalert

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

type Transition struct {
	Event      string
	Raised     bool
	LowTraffic bool
	Reading    Reading
	Owners     []resource.ServiceRef
}

type State uint8

const (
	StateUnknown State = iota
	StateOK
	StateRaised
)

const (
	nameUnknown = "unknown"
	nameOK      = "ok"
	nameRaised  = "raised"
)

func (s State) String() string {
	switch s {
	case StateOK:
		return nameOK
	case StateRaised:
		return nameRaised
	case StateUnknown:
	}
	return nameUnknown
}

type Alert struct {
	Event string
	State State
}

type hysteresis struct {
	raised    bool
	proven    bool
	highRun   int
	clearRun  int
	escalated float64
	lastHigh  time.Time
}

func (h *hysteresis) state() State {
	switch {
	case h.raised:
		return StateRaised
	case h.proven:
		return StateOK
	}
	return StateUnknown
}

func (h *hysteresis) follow(rule *Rule, seen verdict, value float64, now time.Time) bool {
	switch seen {
	case verdictHigh:
		return h.rise(rule, value, now)
	case verdictLow, verdictInsufficient:
		return h.settle(rule, now)
	case verdictSteady:
		h.hold()
	case verdictNoData:
	}
	return false
}

func (h *hysteresis) rise(rule *Rule, value float64, now time.Time) bool {
	h.highRun, h.clearRun, h.lastHigh = h.highRun+1, 0, now
	if h.raised {
		return h.escalate(rule, value)
	}
	if h.highRun < rule.raiseAfter {
		return false
	}
	h.raised, h.escalated = true, value
	return true
}

func (h *hysteresis) escalate(rule *Rule, value float64) bool {
	if !rule.escalates || value <= h.escalated {
		return false
	}
	h.escalated = value
	return true
}

func (h *hysteresis) hold() {
	h.highRun, h.clearRun = 0, 0
}

func (h *hysteresis) settle(rule *Rule, now time.Time) bool {
	h.highRun, h.clearRun = 0, h.clearRun+1
	if !h.raised || h.clearRun < rule.clearAfter || h.holding(rule, now) {
		return false
	}
	h.raised, h.escalated = false, 0
	return true
}

func (h *hysteresis) holding(rule *Rule, now time.Time) bool {
	return rule.holdFor > 0 && now.Sub(h.lastHigh) < rule.holdFor
}

type Evaluator struct {
	rules    []Rule
	states   []hysteresis
	previous []Sample
}

func NewEvaluator(rules []Rule) *Evaluator {
	return &Evaluator{
		rules:    rules,
		states:   make([]hysteresis, len(rules)),
		previous: make([]Sample, len(rules)),
	}
}

func (e *Evaluator) Evaluate(current *Sample) []Transition {
	var transitions []Transition
	for index := range e.rules {
		if transition, changed := e.observe(index, current); changed {
			transitions = append(transitions, transition)
		}
	}
	return transitions
}

func (e *Evaluator) Alerts() []Alert {
	alerts := make([]Alert, len(e.rules))
	for index := range e.rules {
		alerts[index] = Alert{
			Event: e.rules[index].event,
			State: e.states[index].state(),
		}
	}
	return alerts
}

func (e *Evaluator) observe(index int, current *Sample) (Transition, bool) {
	state, rule := &e.states[index], &e.rules[index]
	reading, verdict := rule.read(&e.previous[index], current)
	state.proven = verdict.notAbove()
	if verdict == verdictNoData {
		return Transition{}, false
	}
	e.previous[index] = *current
	transition := Transition{
		Event:      rule.event,
		Raised:     verdict == verdictHigh,
		LowTraffic: verdict == verdictInsufficient,
		Reading:    reading,
	}
	if rule.listOwners {
		transition.Owners = current.Graph.Owners
	}
	return transition, state.follow(rule, verdict, reading.Value, current.Now)
}
