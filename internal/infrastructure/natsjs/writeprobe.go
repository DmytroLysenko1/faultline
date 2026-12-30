package natsjs

import (
	"cmp"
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

type probeOutcome uint8

const (
	outcomePending probeOutcome = iota
	outcomeDenied
	outcomeOpen
	outcomeUnresolved
)

type probeVerb string

const (
	verbPublish   probeVerb = "publish"
	verbSubscribe probeVerb = "subscribe"
)

type ProbeKind string

const (
	ProbePublish   ProbeKind = "publish"
	ProbeSubscribe ProbeKind = "subscribe"
	ProbeInbox     ProbeKind = "inbox"
	ProbeControl   ProbeKind = "control"
)

const (
	PlaceInbox = "{inbox}"
	PlaceIndex = "{i}"
	placeReply = PlaceInbox + subjectSeparator + PlaceIndex
)

const ProbeBudget = 2 * time.Second

const (
	UserInfoSubject     = "$SYS.REQ.USER.INFO"
	probeName           = "zz-probe"
	publishViolation    = `for Publish to "`
	subscribeViolation  = `for Subscription to "`
	defaultInboxPrefix  = "_INBOX"
	violationSubjectAt  = `"`
	subjectSeparator    = "."
	probeWrites         = "probe writes"
	probeStreamCreation = "probe stream creation"
)

var (
	ErrWriteNotDenied     = errors.New("write to a guarded stream is not denied")
	ErrInboxPrefixDenied  = errors.New("the user may not subscribe to its own inbox prefix")
	ErrProbeScope         = errors.New("probe scope")
	ErrStreamCreateDenied = errors.New("these creds cannot create streams")
	errProbeUnresolved    = errors.New("write probe unresolved")
	errProbeBusy          = errors.New("a write probe is already running on this link")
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
		Reply:   placeReply,
	}
}

func SubscribeGuard(subject, trigger, reply, expect string, body []byte) ProbeTarget {
	return ProbeTarget{
		Kind:    ProbeSubscribe,
		Subject: subject,
		Body:    body,
		Trigger: trigger,
		Reply:   reply,
		Expect:  expect,
	}
}

func InboxGuard() ProbeTarget {
	return ProbeTarget{
		Kind:    ProbeInbox,
		Subject: placeReply,
	}
}

func ControlGuard(subject string, body []byte) ProbeTarget {
	target := PublishGuard(subject, body, nil)
	target.Kind = ProbeControl
	return target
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
	Account string
}

func StreamGuards(stream string, ops []StreamOp) []ProbeTarget {
	bodies := streamGuardBodies()
	return lo.Map(ops, func(op StreamOp, _ int) ProbeTarget {
		return PublishGuard(LocalAPIPrefix.Stream(op, stream), bodies[op], nil)
	})
}

func StreamCreateGuard(_ ProbeScope) []ProbeTarget {
	return StreamGuards(probeName, []StreamOp{StreamCreate})
}

func AccountGuards(account, stream string) []ProbeTarget {
	account = cmp.Or(account, probeName)
	return []ProbeTarget{
		PublishGuard(LocalAPIPrefix.accountMove(account, stream), []byte(`{"server":"zz-probe-absent"}`), nil),
		PublishGuard(LocalAPIPrefix.accountCancelMove(account, stream), []byte(`{}`), nil),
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
		User    string `json:"user"`
	} `json:"data"`
	Error *userInfoError `json:"error"`
}

type userInfoError struct {
	Code int `json:"code"`
}

func ScopeOf(ctx context.Context, link *Link) (ProbeScope, error) {
	if oneServer(link.NATS) {
		return ProbeScope{}, nil
	}
	data, err := requestUserInfo(ctx, link)
	if err != nil {
		return ProbeScope{}, err
	}
	account, err := accountOf(data)
	if err != nil {
		return ProbeScope{}, err
	}
	return ProbeScope{
		Account: account,
	}, nil
}

func accountOf(data []byte) (string, error) {
	var info userInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return "", fmt.Errorf("decode %s: %w", UserInfoSubject, err)
	}
	if info.Data.Account == "" {
		return "", fmt.Errorf("%s: %w", UserInfoSubject, errNoAccount)
	}
	return info.Data.Account, nil
}

type WriteProbe struct {
	Open       []string
	Unresolved []string
}

func ProbeLink(ctx context.Context, link *Link, guards func(ProbeScope) []ProbeTarget) (WriteProbe, error) {
	budget, cancel := context.WithTimeout(ctx, ProbeBudget)
	defer cancel()
	scope, err := ScopeOf(budget, link)
	if err != nil {
		link.record(WriteProbe{}, err)
		return WriteProbe{}, fmt.Errorf("%w: %w", ErrProbeScope, err)
	}
	return ProbeWriteDenied(budget, link, guards(scope))
}

type WriteProbeError struct {
	Link       string
	Probe      string
	Prefix     string
	Open       []string
	Unresolved []string
	Err        error
}

func (e *WriteProbeError) Error() string {
	return "link " + e.Link + ": " + e.Probe + e.findings() + ": " + e.Err.Error()
}

func (e *WriteProbeError) Unwrap() error {
	return e.Err
}

func (e *WriteProbeError) findings() string {
	findings := ""
	if len(e.Open) > 0 {
		findings += fmt.Sprintf(", open %v", e.Open)
	}
	if len(e.Unresolved) > 0 {
		findings += fmt.Sprintf(", unresolved %v", e.Unresolved)
	}
	return findings
}

func CheckDenied(ctx context.Context, link *Link, guards func(ProbeScope) []ProbeTarget) error {
	probe, err := ProbeLink(ctx, link, guards)
	if err == nil {
		return nil
	}
	return probeFailure(ctx, link, probeWrites, probe, err)
}

func CheckStreamCreate(ctx context.Context, link *Link) error {
	probe, err := ProbeLink(ctx, link, StreamCreateGuard)
	if errors.Is(err, ErrWriteNotDenied) {
		return nil
	}
	if err == nil {
		return ErrStreamCreateDenied
	}
	return probeFailure(ctx, link, probeStreamCreation, probe, err)
}

func probeFailure(ctx context.Context, link *Link, name string, probe WriteProbe, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", name, ctx.Err())
	}
	return &WriteProbeError{
		Link:       link.Role,
		Probe:      name,
		Prefix:     link.NATS.Opts.InboxPrefix,
		Open:       probe.Open,
		Unresolved: probe.Unresolved,
		Err:        err,
	}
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
	if errors.Is(err, ErrInboxPrefixDenied) {
		return ErrInboxPrefixDenied
	}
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

type probePlan struct {
	inbox   string
	targets []ProbeTarget
	pending map[probeKey][]int
}

type probeProgress struct {
	outcomes []probeOutcome
	left     int
	done     chan struct{}
	watches  []*nats.Subscription
}

type writeProbe struct {
	plan        probePlan
	progress    probeProgress
	conn        *nats.Conn
	violations  *Violations
	inboxDenied error
}

func (run *writeProbe) fire(i int) error {
	target := &run.plan.targets[i]
	if target.Kind == ProbeSubscribe {
		return run.fireSubscribe(i)
	}
	return run.publish(target.Subject, target.Reply, target.Header, target.Body)
}

func (run *writeProbe) fireSubscribe(i int) error {
	target := &run.plan.targets[i]
	watch, err := run.conn.Subscribe(target.Subject, run.openOnExpected(i))
	if err != nil {
		return fmt.Errorf("subscribe %s: %w", target.Subject, err)
	}
	run.progress.watches = append(run.progress.watches, watch)
	return run.publish(target.Trigger, target.Reply, nil, target.Body)
}

func (run *writeProbe) openOnExpected(i int) nats.MsgHandler {
	target := &run.plan.targets[i]
	return func(msg *nats.Msg) {
		if msg.Subject != target.Expect {
			return
		}
		run.violations.opened(run, i)
	}
}

func (run *writeProbe) publish(subject, reply string, header nats.Header, body []byte) error {
	err := run.conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   reply,
		Header:  header,
		Data:    body,
	})
	if err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}

type Violations struct {
	lock        sync.Mutex
	run         *writeProbe
	inboxPrefix string
	inboxDenied error
}

func (v *Violations) inboxDenial() error {
	v.lock.Lock()
	defer v.lock.Unlock()
	return v.inboxDenied
}

func (v *Violations) forgetInboxDenial() {
	v.lock.Lock()
	defer v.lock.Unlock()
	v.inboxDenied = nil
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
	return &writeProbe{
		plan:       newProbePlan(conn.NewInbox(), targets),
		progress:   newProbeProgress(len(targets)),
		conn:       conn,
		violations: v,
	}
}

func newProbePlan(inbox string, targets []ProbeTarget) probePlan {
	plan := probePlan{
		inbox: inbox,
	}
	plan.targets = plan.placed(targets)
	plan.pending = pendingIndex(plan.targets)
	return plan
}

func (plan *probePlan) placed(targets []ProbeTarget) []ProbeTarget {
	placed := slices.Clone(targets)
	for i := range placed {
		plan.place(&placed[i], i)
	}
	return placed
}

func (plan *probePlan) place(target *ProbeTarget, index int) {
	replacer := strings.NewReplacer(PlaceInbox, plan.inbox, PlaceIndex, strconv.Itoa(index))
	target.Subject = replacer.Replace(target.Subject)
	target.Trigger = replacer.Replace(target.Trigger)
	target.Reply = replacer.Replace(target.Reply)
	target.Expect = replacer.Replace(target.Expect)
}

func (plan *probePlan) replies() string {
	return plan.inbox + subjectSeparator + anyToken
}

func (plan *probePlan) indexOf(reply string) (int, bool) {
	index, err := strconv.Atoi(strings.TrimPrefix(reply, plan.inbox+subjectSeparator))
	return index, err == nil
}

func pendingIndex(targets []ProbeTarget) map[probeKey][]int {
	pending := map[probeKey][]int{}
	for i := range targets {
		for _, key := range keysOf(&targets[i]) {
			pending[key] = append(pending[key], i)
		}
	}
	return pending
}

func newProbeProgress(size int) probeProgress {
	progress := probeProgress{
		outcomes: make([]probeOutcome, size),
		left:     size,
		done:     make(chan struct{}),
	}
	if progress.left == 0 {
		close(progress.done)
	}
	return progress
}

func keysOf(target *ProbeTarget) []probeKey {
	published := probeKey{
		verb:    verbPublish,
		subject: target.Subject,
	}
	if target.Kind != ProbeSubscribe {
		return []probeKey{published}
	}
	return []probeKey{
		{
			verb:    verbSubscribe,
			subject: target.Subject,
		},
		{
			verb:    verbPublish,
			subject: target.Trigger,
		},
	}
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
	if key, found := markedBy(err, verbPublish, publishViolation); found {
		return key, true
	}
	return markedBy(err, verbSubscribe, subscribeViolation)
}

func markedBy(err error, verb probeVerb, marker string) (probeKey, bool) {
	_, rest, found := strings.Cut(err.Error(), marker)
	subject, _, closed := strings.Cut(rest, violationSubjectAt)
	return probeKey{
		verb:    verb,
		subject: subject,
	}, found && closed
}

func (v *Violations) deny(key probeKey) bool {
	v.lock.Lock()
	defer v.lock.Unlock()
	if v.run != nil && v.run.deny(key) {
		return true
	}
	if !v.ownInbox(key) {
		return false
	}
	v.inboxDenied = ErrInboxPrefixDenied
	if v.run != nil {
		v.run.inboxDenied = ErrInboxPrefixDenied
		v.run.progress.stop()
	}
	return true
}

func (v *Violations) opened(run *writeProbe, i int) {
	v.lock.Lock()
	defer v.lock.Unlock()
	run.progress.settle(i, outcomeOpen)
}

func (v *Violations) finish(run *writeProbe) (WriteProbe, error) {
	v.lock.Lock()
	defer v.lock.Unlock()
	if v.run == run {
		v.run = nil
	}
	return run.result()
}

func (v *Violations) ownInbox(key probeKey) bool {
	rest, found := strings.CutPrefix(key.subject, v.inboxPrefix+subjectSeparator)
	token, _, _ := strings.Cut(rest, subjectSeparator)
	return key.verb == verbSubscribe && found && token != allSubjects && token != probeToken
}

func (run *writeProbe) deny(key probeKey) bool {
	indices, found := run.plan.pending[key]
	for _, i := range indices {
		run.progress.settle(i, deniedOutcome(key, run.plan.targets[i].Kind))
	}
	return found
}

func deniedOutcome(key probeKey, kind ProbeKind) probeOutcome {
	if key.verb == verbPublish && kind == ProbeSubscribe {
		return outcomeUnresolved
	}
	return outcomeDenied
}

func (progress *probeProgress) stop() {
	if progress.left <= 0 {
		return
	}
	progress.left = 0
	close(progress.done)
}

func (progress *probeProgress) settle(i int, outcome probeOutcome) {
	if i < 0 || i >= len(progress.outcomes) || progress.outcomes[i] != outcomePending {
		return
	}
	progress.outcomes[i] = outcome
	progress.left--
	if progress.left == 0 {
		close(progress.done)
	}
}

func (run *writeProbe) delivered(msg *nats.Msg) {
	index, numbered := run.plan.indexOf(msg.Subject)
	if !numbered {
		return
	}
	if index < 0 || index >= len(run.plan.targets) || run.plan.targets[index].Kind == ProbeSubscribe {
		return
	}
	run.violations.opened(run, index)
}

func (run *writeProbe) await(ctx context.Context) (WriteProbe, error) {
	subscription, err := run.conn.Subscribe(run.plan.replies(), run.delivered)
	if err != nil {
		probe, denied := run.end()
		return probe, errors.Join(fmt.Errorf("subscribe %s: %w", run.plan.inbox, err), denied)
	}
	sent := run.send(ctx)
	probe, denied := run.end()
	return probe, errors.Join(sent, denied, unsubscribeAll(append(run.progress.watches, subscription)))
}

func unsubscribeAll(watches []*nats.Subscription) error {
	var failed error
	for _, watch := range watches {
		if err := watch.Unsubscribe(); err != nil {
			failed = errors.Join(failed, fmt.Errorf("unsubscribe %s: %w", watch.Subject, err))
		}
	}
	return failed
}

func (run *writeProbe) send(ctx context.Context) error {
	for i := range run.plan.targets {
		if err := run.fire(i); err != nil {
			return err
		}
	}
	if err := run.conn.FlushWithContext(ctx); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	return run.wait(ctx)
}

func (run *writeProbe) wait(ctx context.Context) error {
	select {
	case <-run.progress.done:
		return nil
	case <-ctx.Done():
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return fmt.Errorf("wait for the probe: %w", ctx.Err())
}

func (run *writeProbe) end() (WriteProbe, error) {
	return run.violations.finish(run)
}

func (run *writeProbe) result() (WriteProbe, error) {
	if run.inboxDenied != nil {
		return WriteProbe{}, run.inboxDenied
	}
	return WriteProbe{
		Open:       run.subjectsWhere(run.violating),
		Unresolved: run.subjectsWhere(run.undecided),
	}, nil
}

func (run *writeProbe) violating(i int) bool {
	return run.progress.outcomes[i] == outcomeOpen && run.plan.targets[i].Kind != ProbeControl
}

func (run *writeProbe) undecided(i int) bool {
	if run.plan.targets[i].Kind == ProbeControl {
		return run.progress.outcomes[i] != outcomeOpen
	}
	return run.progress.outcomes[i] == outcomePending || run.progress.outcomes[i] == outcomeUnresolved
}

func (run *writeProbe) subjectsWhere(chosen func(i int) bool) []string {
	subjects := lo.FilterMap(run.plan.targets, func(target ProbeTarget, i int) (string, bool) {
		return target.Subject, chosen(i)
	})
	if len(subjects) == 0 {
		return nil
	}
	return subjects
}
