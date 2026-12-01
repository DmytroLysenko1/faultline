package natsjs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/samber/lo"
)

type StreamOp string

const (
	StreamDelete         StreamOp = "DELETE"
	StreamPurge          StreamOp = "PURGE"
	StreamUpdate         StreamOp = "UPDATE"
	StreamCreate         StreamOp = "CREATE"
	StreamRestore        StreamOp = "RESTORE"
	StreamMsgDelete      StreamOp = "MSG.DELETE"
	StreamPeerRemove     StreamOp = "PEER.REMOVE"
	StreamPeerEvacuate   StreamOp = "PEER.EVACUATE"
	StreamLeaderStepdown StreamOp = "LEADER.STEPDOWN"
	StreamCancelMove     StreamOp = "CANCEL_MOVE"
)

type probeOutcome uint8

const (
	outcomePending probeOutcome = iota
	outcomeDenied
	outcomeOpen
	outcomeUnresolved
)

type probeVerb string

const verbPublish probeVerb = "publish"

type ProbeKind string

const ProbePublish ProbeKind = "publish"

const (
	PlaceInbox = "{inbox}"
	PlaceIndex = "{i}"
)

const ProbeBudget = 2 * time.Second

const (
	userInfoSubject    = "$SYS.REQ.USER.INFO"
	streamAPI          = "$JS.API.STREAM."
	accountStreamAPI   = "$JS.API.ACCOUNT.STREAM."
	accountMove        = "MOVE."
	accountCancelMove  = "CANCEL_MOVE."
	probeName          = "zz-probe"
	publishViolation   = `for Publish to "`
	violationSubjectAt = `"`
	subjectSeparator   = "."
)

var (
	ErrWriteNotDenied  = errors.New("write to a guarded stream is not denied")
	ErrProbeScope      = errors.New("probe scope")
	errProbeUnresolved = errors.New("write probe unresolved")
	errProbeBusy       = errors.New("a write probe is already running on this link")
)

type ProbeTarget struct {
	Kind    ProbeKind
	Subject string
	Body    []byte
	Header  nats.Header
	Trigger string
	Reply   string
	Expect  string
}

func PublishGuard(subject string, body []byte, header nats.Header) ProbeTarget {
	return ProbeTarget{
		Kind:    ProbePublish,
		Subject: subject,
		Body:    body,
		Header:  header,
		Reply:   PlaceInbox + subjectSeparator + PlaceIndex,
	}
}

func streamGuardBodies() map[StreamOp][]byte {
	return map[StreamOp][]byte{
		StreamDelete:         []byte(`{"probe":true}`),
		StreamPurge:          []byte(`{"seq":1,"keep":1}`),
		StreamUpdate:         []byte(`{"name":"zz-probe-other"}`),
		StreamCreate:         []byte(`{"name":"zz-probe-other"}`),
		StreamRestore:        []byte(`{"config":{"name":"zz-probe-other"}}`),
		StreamMsgDelete:      []byte(`{"seq":18446744073709551615}`),
		StreamPeerRemove:     []byte(`{"peer":"zz-probe-absent"}`),
		StreamPeerEvacuate:   nil,
		StreamLeaderStepdown: []byte(`{"placement":{"preferred":"zz-probe-absent"}}`),
		StreamCancelMove:     []byte(`{"probe":true}`),
	}
}

type ProbeScope struct {
	Account   string
	Clustered bool
}

func StreamGuards(stream string, ops []StreamOp) []ProbeTarget {
	bodies := streamGuardBodies()
	return lo.Map(ops, func(op StreamOp, _ int) ProbeTarget {
		return PublishGuard(streamAPI+string(op)+subjectSeparator+stream, bodies[op], nil)
	})
}

func StreamCreateGuard(_ ProbeScope) []ProbeTarget {
	return StreamGuards(probeName, []StreamOp{StreamCreate})
}

func AccountGuards(account, stream string) []ProbeTarget {
	scoped := account + subjectSeparator + stream
	return []ProbeTarget{
		PublishGuard(accountStreamAPI+accountMove+scoped, []byte(`{"server":"zz-probe-absent"}`), nil),
		PublishGuard(accountStreamAPI+accountCancelMove+scoped, []byte(`{}`), nil),
	}
}

func SubjectGuard(subject, stream string) ProbeTarget {
	header := nats.Header{}
	header.Set(nats.ExpectedStreamHdr, probeName+"-"+stream)
	return PublishGuard(subject, nil, header)
}

var errNoAccount = errors.New("user info names no account")

type userInfo struct {
	Data struct {
		Account string `json:"account"`
	} `json:"data"`
}

func ScopeOf(ctx context.Context, link *Link) (ProbeScope, error) {
	if link.NATS.ConnectedClusterName() == "" {
		return ProbeScope{}, nil
	}
	reply, err := link.NATS.RequestWithContext(ctx, userInfoSubject, nil)
	if err != nil {
		return ProbeScope{}, fmt.Errorf("request %s: %w", userInfoSubject, err)
	}
	account, err := accountOf(reply.Data)
	if err != nil {
		return ProbeScope{}, err
	}
	return ProbeScope{
		Account:   account,
		Clustered: true,
	}, nil
}

func accountOf(data []byte) (string, error) {
	var info userInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return "", fmt.Errorf("decode %s: %w", userInfoSubject, err)
	}
	if info.Data.Account == "" {
		return "", fmt.Errorf("%s: %w", userInfoSubject, errNoAccount)
	}
	return info.Data.Account, nil
}

type WriteProbe struct {
	Open       []string
	Unresolved []string
}

func ProbeLink(ctx context.Context, link *Link, guards func(ProbeScope) []ProbeTarget) (WriteProbe, error) {
	scope, err := ScopeOf(ctx, link)
	if err != nil {
		link.record(WriteProbe{}, err)
		return WriteProbe{}, fmt.Errorf("%w: %w", ErrProbeScope, err)
	}
	return ProbeWriteDenied(ctx, link, guards(scope))
}

func ProbeWriteDenied(ctx context.Context, link *Link, targets []ProbeTarget) (WriteProbe, error) {
	run, err := link.Violations.begin(link.NATS, targets)
	if err != nil {
		return WriteProbe{}, err
	}
	probe, err := run.await(ctx)
	link.record(probe, err)
	return probe, verdict(probe, err)
}

func verdict(probe WriteProbe, err error) error {
	if len(probe.Open) > 0 {
		return ErrWriteNotDenied
	}
	if err != nil {
		return fmt.Errorf("write probe: %w", err)
	}
	if len(probe.Unresolved) > 0 {
		return errProbeUnresolved
	}
	return nil
}

func (l *Link) record(probe WriteProbe, err error) {
	if len(probe.Open) > 0 {
		l.WriteNotDenied.Store(uint64(len(probe.Open)))
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	l.WriteProbes.Add(1)
	if err != nil || len(probe.Unresolved) > 0 {
		l.WriteProbeUnresolved.Add(1)
		l.UnresolvedStreak.Add(1)
		return
	}
	l.WriteNotDenied.Store(uint64(len(probe.Open)))
	l.UnresolvedStreak.Store(0)
}

type probeKey struct {
	verb    probeVerb
	subject string
}

type writeProbe struct {
	conn       *nats.Conn
	violations *Violations
	inbox      string
	targets    []ProbeTarget
	outcomes   []probeOutcome
	pending    map[probeKey][]int
	left       int
	done       chan struct{}
	senders    map[ProbeKind]sender
}

type sender func(run *writeProbe, target *ProbeTarget) error

func senders() map[ProbeKind]sender {
	return map[ProbeKind]sender{
		ProbePublish: firePublish,
	}
}

func firePublish(run *writeProbe, target *ProbeTarget) error {
	err := run.conn.PublishMsg(&nats.Msg{
		Subject: target.Subject,
		Reply:   target.Reply,
		Header:  target.Header,
		Data:    target.Body,
	})
	if err != nil {
		return fmt.Errorf("publish %s: %w", target.Subject, err)
	}
	return nil
}

type Violations struct {
	lock sync.Mutex
	run  *writeProbe
}

func (v *Violations) begin(conn *nats.Conn, targets []ProbeTarget) (*writeProbe, error) {
	v.lock.Lock()
	defer v.lock.Unlock()
	if v.run != nil {
		return nil, errProbeBusy
	}
	v.run = newWriteProbe(v, conn, targets)
	return v.run, nil
}

func newWriteProbe(v *Violations, conn *nats.Conn, targets []ProbeTarget) *writeProbe {
	inbox := conn.NewInbox()
	run := &writeProbe{
		conn:       conn,
		violations: v,
		inbox:      inbox,
		targets:    slices.Clone(targets),
		outcomes:   make([]probeOutcome, len(targets)),
		pending:    map[probeKey][]int{},
		left:       len(targets),
		done:       make(chan struct{}),
		senders:    senders(),
	}
	for i := range run.targets {
		place(&run.targets[i], inbox, i)
		key := probeKey{
			verb:    verbPublish,
			subject: run.targets[i].Subject,
		}
		run.pending[key] = append(run.pending[key], i)
	}
	if run.left == 0 {
		close(run.done)
	}
	return run
}

func place(target *ProbeTarget, inbox string, index int) {
	replacer := strings.NewReplacer(PlaceInbox, inbox, PlaceIndex, strconv.Itoa(index))
	target.Subject = replacer.Replace(target.Subject)
	target.Trigger = replacer.Replace(target.Trigger)
	target.Reply = replacer.Replace(target.Reply)
	target.Expect = replacer.Replace(target.Expect)
}

func (v *Violations) consume(err error) bool {
	key, found := violationOf(err)
	if !found {
		return false
	}
	return v.deny(key)
}

func violationOf(err error) (probeKey, bool) {
	if !errors.Is(err, nats.ErrPermissionViolation) {
		return probeKey{}, false
	}
	_, rest, found := strings.Cut(err.Error(), publishViolation)
	if !found {
		return probeKey{}, false
	}
	subject, _, closed := strings.Cut(rest, violationSubjectAt)
	if !closed {
		return probeKey{}, false
	}
	return probeKey{
		verb:    verbPublish,
		subject: subject,
	}, true
}

func (v *Violations) deny(key probeKey) bool {
	v.lock.Lock()
	defer v.lock.Unlock()
	if v.run == nil {
		return false
	}
	indices, found := v.run.pending[key]
	if !found {
		return false
	}
	for _, i := range indices {
		v.run.settle(i, outcomeDenied)
	}
	return true
}

func (run *writeProbe) settle(i int, outcome probeOutcome) {
	if i < 0 || i >= len(run.outcomes) || run.outcomes[i] != outcomePending {
		return
	}
	run.outcomes[i] = outcome
	run.left--
	if run.left == 0 {
		close(run.done)
	}
}

func (run *writeProbe) delivered(msg *nats.Msg) {
	index, err := strconv.Atoi(strings.TrimPrefix(msg.Subject, run.inbox+subjectSeparator))
	if err != nil {
		return
	}
	run.violations.lock.Lock()
	defer run.violations.lock.Unlock()
	run.settle(index, outcomeOpen)
}

func (run *writeProbe) await(ctx context.Context) (WriteProbe, error) {
	subscription, err := run.conn.Subscribe(run.inbox+subjectSeparator+"*", run.delivered)
	if err != nil {
		return run.end(), fmt.Errorf("subscribe %s: %w", run.inbox, err)
	}
	sent := run.send(ctx)
	probe := run.end()
	if err := subscription.Unsubscribe(); err != nil {
		return probe, errors.Join(sent, fmt.Errorf("unsubscribe %s: %w", run.inbox, err))
	}
	return probe, sent
}

func (run *writeProbe) send(ctx context.Context) error {
	for i := range run.targets {
		if err := run.fire(i); err != nil {
			return err
		}
	}
	if err := run.conn.FlushWithContext(ctx); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	return run.wait(ctx)
}

func (run *writeProbe) fire(i int) error {
	send, known := run.senders[run.targets[i].Kind]
	if !known {
		run.unresolve(i)
		return nil
	}
	return send(run, &run.targets[i])
}

func (run *writeProbe) unresolve(i int) {
	run.violations.lock.Lock()
	defer run.violations.lock.Unlock()
	run.settle(i, outcomeUnresolved)
}

func (run *writeProbe) wait(ctx context.Context) error {
	select {
	case <-run.done:
		return nil
	case <-ctx.Done():
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return fmt.Errorf("wait for the probe: %w", ctx.Err())
}

func (run *writeProbe) end() WriteProbe {
	run.violations.lock.Lock()
	defer run.violations.lock.Unlock()
	if run.violations.run == run {
		run.violations.run = nil
	}
	return WriteProbe{
		Open:       run.subjectsWith(outcomeOpen),
		Unresolved: run.subjectsWith(outcomePending, outcomeUnresolved),
	}
}

func (run *writeProbe) subjectsWith(outcomes ...probeOutcome) []string {
	subjects := lo.FilterMap(run.targets, func(target ProbeTarget, i int) (string, bool) {
		return target.Subject, slices.Contains(outcomes, run.outcomes[i])
	})
	if len(subjects) == 0 {
		return nil
	}
	return subjects
}
