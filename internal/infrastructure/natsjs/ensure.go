package natsjs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	firstRetryWait = 100 * time.Millisecond
	lastRetryWait  = time.Second
	attemptTimeout = time.Second
	appearWithin   = 5 * time.Second
	refusedWithin  = 500 * time.Millisecond
	missingStream  = "missing"
	presentStream  = "present"
	fieldStream    = "stream"

	fieldDuplicateWindow = "duplicate_window"
	fieldNewerTopology   = "newer_topology"
	fieldMaxBytes        = "max_bytes"
)

type Drift struct {
	Stream string
	Field  string
	Want   string
	Got    string
	Ratio  float64
}

func (d Drift) String() string {
	return fmt.Sprintf("%s %s: want %s, nats has %s", d.Stream, d.Field, d.Want, d.Got)
}

type DriftError struct {
	Drifts []Drift
}

func (e *DriftError) Error() string {
	parts := make([]string, 0, len(e.Drifts))
	for _, drift := range e.Drifts {
		parts = append(parts, drift.String())
	}
	return fmt.Sprintf("%v: %s", ErrStreamDrift, strings.Join(parts, "; "))
}

func (e *DriftError) Unwrap() error {
	return ErrStreamDrift
}

type field struct {
	name    string
	mutable bool
	value   func(*jetstream.StreamConfig) string
}

var fields = []field{
	{name: "subjects", value: func(c *jetstream.StreamConfig) string {
		return strings.Join(c.Subjects, ",")
	}},
	{name: "retention", value: func(c *jetstream.StreamConfig) string {
		return c.Retention.String()
	}},
	{name: "discard", value: func(c *jetstream.StreamConfig) string {
		return c.Discard.String()
	}},
	{name: "storage", value: func(c *jetstream.StreamConfig) string {
		return c.Storage.String()
	}},
	{name: "replicas", value: func(c *jetstream.StreamConfig) string {
		return strconv.Itoa(c.Replicas)
	}},
	{name: "max_age", value: func(c *jetstream.StreamConfig) string {
		return c.MaxAge.String()
	}},
	{name: "allow_direct", mutable: true, value: func(c *jetstream.StreamConfig) string {
		return strconv.FormatBool(c.AllowDirect)
	}},
	{name: "max_msg_size", value: func(c *jetstream.StreamConfig) string {
		return strconv.Itoa(int(c.MaxMsgSize))
	}},
	{name: metaPartitions, value: func(c *jetstream.StreamConfig) string {
		return c.Metadata[metaPartitions]
	}},
	{name: fieldMaxBytes, mutable: true, value: func(c *jetstream.StreamConfig) string {
		return strconv.FormatInt(c.MaxBytes, 10)
	}},
	{name: fieldDuplicateWindow, mutable: true, value: func(c *jetstream.StreamConfig) string {
		return c.Duplicates.String()
	}},
	{name: "compression", mutable: true, value: func(c *jetstream.StreamConfig) string {
		return c.Compression.String()
	}},
	{name: metaVersion, mutable: true, value: func(c *jetstream.StreamConfig) string {
		return c.Metadata[metaVersion]
	}},
}

var (
	errStreamNotVisible = errors.New("a just-created stream is not visible yet")
	errNoAnswer         = errors.New("no answer from NATS")
)

var (
	immutableFields = lo.Filter(fields, func(f field, _ int) bool {
		return !f.mutable
	})
	mutableFields = lo.Filter(fields, func(f field, _ int) bool {
		return f.mutable
	})
)

type plan struct {
	want   *jetstream.StreamConfig
	create bool
}

type writer struct {
	js jetstream.JetStream
}

func (c *Conn) EnsureTopology(ctx context.Context, topology Topology) error {
	js, err := c.control(topology)
	if err != nil {
		return err
	}
	streams := writer{
		js: js,
	}
	if err := streams.ensurePartitions(ctx, topology); err != nil {
		return err
	}
	return streams.ensureDeadLetters(ctx, topology)
}

func (w writer) ensurePartitions(ctx context.Context, topology Topology) error {
	plans, drifts, err := planStreams(ctx, w.js, topology)
	if err != nil || len(drifts) > 0 {
		return errors.Join(err, driftError(drifts))
	}
	return w.applyAll(ctx, plans)
}

func (w writer) ensureDeadLetters(ctx context.Context, topology Topology) error {
	next, drifts, err := planStream(ctx, w.js, new(topology.deadLetterConfig()))
	if err == nil && len(drifts) == 0 {
		err = w.apply(ctx, next)
	}
	if err = errors.Join(err, driftError(drifts)); err != nil {
		return fmt.Errorf("%w: %w", ErrDeadLetterTopology, err)
	}
	return nil
}

func (w writer) applyAll(ctx context.Context, plans []plan) error {
	for _, next := range plans {
		if err := w.apply(ctx, next); err != nil {
			return err
		}
	}
	return nil
}

type Verification struct {
	Blocking []Drift
	Notes    []Drift
}

func (v Verification) RepairedByProvision() bool {
	return len(v.Blocking) > 0 && lo.EveryBy(v.Blocking, ensureRepairs)
}

func ensureRepairs(drift Drift) bool {
	return drift.Field == fieldStream ||
		drift.Field == fieldDuplicateWindow ||
		drift.Field == metaVersion
}

func (c *Conn) VerifyTopology(ctx context.Context, topology Topology) (Verification, error) {
	js, err := c.control(topology)
	if err != nil {
		return Verification{}, err
	}
	var verified Verification
	configs := topology.StreamConfigs()
	for i := range configs {
		found, err := verifyStream(ctx, js, &configs[i])
		if err != nil {
			return Verification{}, err
		}
		verified.Blocking = append(verified.Blocking, found.Blocking...)
		verified.Notes = append(verified.Notes, found.Notes...)
	}
	return verified, driftError(verified.Blocking)
}

func (c *Conn) OverUsed(ctx context.Context, topology Topology) ([]Drift, error) {
	js, err := c.control(topology)
	if err != nil {
		return nil, err
	}
	var overused []Drift
	configs := topology.StreamConfigs()
	for i := range configs {
		info, err := StreamInfo(ctx, js, configs[i].Name)
		if err != nil {
			return nil, err
		}
		overused = append(overused, UsedAbove(info.Config.Name, info.Config.MaxBytes, StoredBytes(info))...)
	}
	return overused, nil
}

func (c *Conn) control(topology Topology) (jetstream.JetStream, error) {
	if err := topology.Validate(); err != nil {
		return nil, err
	}
	return c.ControlJetStream()
}

func (c *Conn) ControlJetStream() (jetstream.JetStream, error) {
	js, err := jetstream.New(c.Control.NATS)
	if err != nil {
		return nil, fmt.Errorf("jetstream on the control connection: %w", err)
	}
	return js, nil
}

func planStreams(ctx context.Context, js jetstream.JetStream, topology Topology) ([]plan, []Drift, error) {
	plans := make([]plan, 0, topology.Partitions)
	var drifts []Drift
	for partition := range topology.Partitions {
		next, found, err := planStream(ctx, js, new(topology.config(uint16(partition))))
		if err != nil {
			return nil, nil, err
		}
		plans, drifts = append(plans, next), append(drifts, found...)
	}
	return plans, drifts, nil
}

func planStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) (plan, []Drift, error) {
	got, err := StreamInfo(ctx, js, want.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return plan{
			want:   want,
			create: true,
		}, nil, nil
	}
	if err != nil {
		return plan{}, nil, err
	}
	return plan{
		want: want,
	}, olderOrDrift(want, &got.Config), nil
}

type configReader func(ctx context.Context, js jetstream.JetStream, name string) (*jetstream.StreamInfo, error)

func (w writer) apply(ctx context.Context, next plan) error {
	if err := w.createOrUpdate(ctx, next); err != nil {
		return wrapStream("ensure", next.want.Name, err)
	}
	return readBack(ctx, w.js, next.want, next.reader())
}

func (p plan) reader() configReader {
	if p.create {
		return visibleStreamInfo
	}
	return StreamInfo
}

func (w writer) createOrUpdate(ctx context.Context, next plan) error {
	if next.create {
		return w.create(ctx, next.want)
	}
	got, err := StreamInfo(ctx, w.js, next.want.Name)
	if err != nil {
		return err
	}
	return w.update(ctx, next.want, got)
}

func (w writer) create(ctx context.Context, want *jetstream.StreamConfig) error {
	refusal := retrying(ctx, func(attempt context.Context) error {
		_, err := w.js.CreateStream(attempt, *want)
		return err
	})
	if refusal == nil {
		return nil
	}
	got, err := FoundAfterRefusal(ctx, w.js, want.Name, refusal)
	if err != nil {
		return err
	}
	return w.update(ctx, want, got)
}

func (w writer) update(ctx context.Context, want *jetstream.StreamConfig, got *jetstream.StreamInfo) error {
	if drifts := olderOrDrift(want, &got.Config); len(drifts) > 0 {
		return driftError(drifts)
	}
	return retrying(ctx, func(attempt context.Context) error {
		_, err := w.js.UpdateStream(attempt, *want)
		return err
	})
}

func readBack(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig, read configReader) error {
	got, err := read(ctx, js, want.Name)
	if err != nil {
		return err
	}
	return driftError(compare(want, &got.Config, fields))
}

func verifyStream(ctx context.Context, js jetstream.JetStream, want *jetstream.StreamConfig) (Verification, error) {
	info, err := StreamInfo(ctx, js, want.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return missingVerification(want.Name), nil
	}
	if err != nil {
		return Verification{}, err
	}
	got := &info.Config
	verified := Verification{
		Blocking: append(compare(want, got, immutableFields), shorterWindow(want, got)...),
		Notes:    compare(want, got, mutableFields),
	}
	return verified.strict(want, got), nil
}

func missingVerification(stream string) Verification {
	return Verification{
		Blocking: []Drift{{
			Stream: stream,
			Field:  fieldStream,
			Want:   presentStream,
			Got:    missingStream,
		}},
	}
}

func shorterWindow(want, got *jetstream.StreamConfig) []Drift {
	if got.Duplicates >= want.Duplicates {
		return nil
	}
	return []Drift{{
		Stream: want.Name,
		Field:  fieldDuplicateWindow,
		Want:   want.Duplicates.String(),
		Got:    got.Duplicates.String(),
	}}
}

func (v Verification) strict(want, got *jetstream.StreamConfig) Verification {
	version, drifted := lo.Find(v.Notes, isVersion)
	if !drifted {
		return v
	}
	if newer(got, want) {
		version.Field = fieldNewerTopology
	}
	return Verification{
		Blocking: append(v.Blocking, version),
		Notes: lo.Reject(v.Notes, func(drift Drift, _ int) bool {
			return isVersion(drift)
		}),
	}
}

func isVersion(drift Drift) bool {
	return drift.Field == metaVersion
}

func StreamInfo(ctx context.Context, js jetstream.JetStream, name string) (*jetstream.StreamInfo, error) {
	return readStreamInfo(ctx, js, name, Temporary)
}

func FoundAfterRefusal(
	ctx context.Context,
	js jetstream.JetStream,
	name string,
	refusal error,
) (*jetstream.StreamInfo, error) {
	if errors.Is(refusal, jetstream.ErrStreamNameAlreadyInUse) {
		return visibleStreamInfo(ctx, js, name)
	}
	info, err := streamInfoWithin(ctx, js, name, refusedWithin)
	if err != nil {
		return nil, refusal
	}
	return info, nil
}

func visibleStreamInfo(ctx context.Context, js jetstream.JetStream, name string) (*jetstream.StreamInfo, error) {
	return streamInfoWithin(ctx, js, name, appearWithin)
}

func streamInfoWithin(
	ctx context.Context,
	js jetstream.JetStream,
	name string,
	within time.Duration,
) (*jetstream.StreamInfo, error) {
	appearing, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	answers := lastAnswer{
		err: errNoAnswer,
	}
	info, err := readStreamInfo(appearing, js, name, answers.stillAppearing)
	if err != nil && ctx.Err() == nil && appearing.Err() != nil {
		return nil, fmt.Errorf("%w: %s within %s: %s", errStreamNotVisible, name, within, answers.err.Error())
	}
	return info, err
}

type lastAnswer struct {
	err error
}

func (l *lastAnswer) stillAppearing(err error) bool {
	if !errors.Is(err, context.DeadlineExceeded) {
		l.err = err
	}
	return Temporary(err) || errors.Is(err, jetstream.ErrStreamNotFound)
}

func readStreamInfo(
	ctx context.Context,
	js jetstream.JetStream,
	name string,
	retryable func(err error) bool,
) (*jetstream.StreamInfo, error) {
	var info *jetstream.StreamInfo
	err := retry.Do(ctx, retryPolicy(retryable), func(attempt context.Context) error {
		stream, err := js.Stream(attempt, name)
		if err != nil {
			return err
		}
		info = stream.CachedInfo()
		return nil
	})
	if err != nil {
		return nil, wrapStream("read", name, err)
	}
	return info, nil
}

func retrying(ctx context.Context, call func(attempt context.Context) error) error {
	return retry.Do(ctx, retryPolicy(Temporary), call)
}

func retryPolicy(retryable func(err error) bool) *retry.Policy {
	return &retry.Policy{
		Attempt:   attemptTimeout,
		FirstWait: firstRetryWait,
		MaxWait:   lastRetryWait,
		Retryable: retryable,
	}
}

func olderOrDrift(want, got *jetstream.StreamConfig) []Drift {
	drifts := compare(want, got, immutableFields)
	if newer(got, want) {
		drifts = append(drifts, Drift{
			Stream: want.Name,
			Field:  metaVersion,
			Want:   want.Metadata[metaVersion],
			Got:    got.Metadata[metaVersion],
		})
	}
	return drifts
}

func compare(want, got *jetstream.StreamConfig, compared []field) []Drift {
	var drifts []Drift
	for _, f := range compared {
		if wanted, found := f.value(want), f.value(got); wanted != found {
			drifts = append(drifts, Drift{
				Stream: want.Name,
				Field:  f.name,
				Want:   wanted,
				Got:    found,
			})
		}
	}
	return drifts
}

func newer(got, want *jetstream.StreamConfig) bool {
	gotVersion, gotErr := strconv.Atoi(got.Metadata[metaVersion])
	wantVersion, wantErr := strconv.Atoi(want.Metadata[metaVersion])
	return gotErr != nil ||
		wantErr != nil ||
		gotVersion > wantVersion
}

func driftError(drifts []Drift) error {
	if len(drifts) == 0 {
		return nil
	}
	return &DriftError{
		Drifts: drifts,
	}
}

func wrapStream(action, name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s stream %s: %w", action, name, err)
}

func Temporary(err error) bool {
	if err == nil {
		return false
	}
	failure := Classify(err)
	return failure.Reason.retryable() ||
		failure.Code == uint16(CodeNoSuitablePeers)
}
