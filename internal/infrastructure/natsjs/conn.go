package natsjs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
)

var (
	ErrInvalidConnOptions = errors.New("invalid nats connection options")
	errNoOptions          = errors.New("none given")
	errMissing            = errors.New("must be set")
	errNoClock            = errors.New("a clock is required")
)

const (
	FieldURLs        fielderr.Name = "natsjs.URLs"
	FieldName        fielderr.Name = "natsjs.Name"
	FieldTLSCAFile   fielderr.Name = "natsjs.TLSCAFile"
	FieldTLSCertFile fielderr.Name = "natsjs.TLSCertFile"
	FieldTLSKeyFile  fielderr.Name = "natsjs.TLSKeyFile"
	FieldTimeouts    fielderr.Name = "natsjs.Timeouts"
)

const (
	CloseBudget  = 500 * time.Millisecond
	drainTimeout = 300 * time.Millisecond
	tlsScheme    = "tls"
)

var errLinksUnsettled = errors.New("nats links did not report closed within the settle wait")

const (
	rolePublish = "publish"
	roleFeed    = "feed"
	roleControl = "control"
	roleProbe   = "probe"

	unclassifiedAsync = "unclassified"
	maxAsyncClasses   = 16
	asyncNetPrefix    = "net "
	asyncRepeatPeriod = time.Minute

	noReconnectBuffer = -1
	reconnectForever  = -1

	closedCallbackWait = time.Second
)

var roles = [...]string{rolePublish, roleFeed, roleControl}

type clock interface {
	Now() time.Time
}

type ConnOptions struct {
	URLs           []string
	CredsFile      string
	TLSCAFile      string
	TLSCertFile    string
	TLSKeyFile     string
	Name           string
	ConnectTimeout time.Duration
	Logger         *slog.Logger
	Clock          clock
	Reprobe        chan<- *Link
	InboxPrefix    string
	Identity       Identity
}

func (o *ConnOptions) Validate() error {
	if o == nil {
		return errNoOptions
	}
	return errors.Join(o.checkWiring(), o.checkTransport())
}

func (o *ConnOptions) admit() error {
	if err := o.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConnOptions, err)
	}
	return nil
}

func (o *ConnOptions) checkWiring() error {
	return errors.Join(o.checkURLs(), o.checkName(), o.checkClock(), o.checkClientCertificate(), o.checkTimeouts())
}

func (o *ConnOptions) checkURLs() error {
	if len(o.URLs) > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldURLs,
		Err:   errMissing,
	}
}

func (o *ConnOptions) checkName() error {
	if o.Name != "" {
		return nil
	}
	return &fielderr.Error{
		Field: FieldName,
		Err:   errMissing,
	}
}

func (o *ConnOptions) checkClock() error {
	if o.Clock != nil {
		return nil
	}
	return errNoClock
}

func (o *ConnOptions) checkClientCertificate() error {
	return fielderr.RequiredTogether(FieldTLSCertFile, o.TLSCertFile, FieldTLSKeyFile, o.TLSKeyFile)
}

func (o *ConnOptions) checkTimeouts() error {
	if o.ConnectTimeout > 0 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldTimeouts,
		Err:   fmt.Errorf("connect timeout %s %w", o.ConnectTimeout, fielderr.ErrNotPositive),
	}
}

func (o *ConnOptions) checkTransport() error {
	if o.TLSCAFile != "" || o.TLSCertFile != "" {
		return nil
	}
	plaintext := make([]error, 0, len(o.URLs))
	for index, raw := range o.URLs {
		plaintext = append(plaintext, plaintextOffLoopback(index, raw))
	}
	return errors.Join(plaintext...)
}

func plaintextOffLoopback(index int, raw string) error {
	parsed, err := url.Parse(raw)
	if err == nil && (parsed.Scheme == tlsScheme || netaddr.LoopbackLiteral(parsed.Host)) {
		return nil
	}
	return &fielderr.Error{
		Field:      FieldURLs,
		Err:        fmt.Errorf("url %d %w, use tls:// or", index+1, netaddr.ErrNotLoopback),
		SetInstead: []fielderr.Name{FieldTLSCAFile},
	}
}

type Link struct {
	Role                 string
	NATS                 *nats.Conn
	Closed               <-chan struct{}
	Violations           *Violations
	Identity             Identity
	Disconnects          atomic.Uint64
	Reconnects           atomic.Uint64
	AsyncErrors          atomic.Uint64
	WriteNotDenied       atomic.Uint64
	WriteProbes          atomic.Uint64
	WriteProbeUnresolved atomic.Uint64
	UnresolvedStreak     atomic.Uint64
}

type Conn struct {
	Publish *Link
	Feed    *Link
	Control *Link
}

func Dial(ctx context.Context, options *ConnOptions) (*Conn, error) {
	if err := options.admit(); err != nil {
		return nil, err
	}
	budget, cancel := context.WithTimeout(ctx, options.dialBudget())
	defer cancel()
	links := make([]*Link, 0, len(roles))
	for _, role := range roles {
		link, err := connect(budget, options, role)
		if err != nil {
			return nil, errors.Join(err, closeAll(ctx, links))
		}
		links = append(links, link)
	}
	conn := &Conn{
		Publish: links[0],
		Feed:    links[1],
		Control: links[2],
	}
	if err := payloadsFit(links); err != nil {
		return nil, errors.Join(err, closeAll(ctx, links))
	}
	return conn, nil
}

func (o *ConnOptions) dialBudget() time.Duration {
	return time.Duration(len(roles)) * o.ConnectTimeout * time.Duration(len(o.URLs))
}

type URLFailure struct {
	Host   string
	Reason DialReason
	Err    error
}

func DialEach(ctx context.Context, options *ConnOptions) ([]URLFailure, error) {
	if err := options.admit(); err != nil {
		return nil, err
	}
	probed := make([]URLFailure, 0, len(options.URLs))
	for _, raw := range options.URLs {
		result, err := probe(ctx, options, raw)
		if err != nil {
			return nil, err
		}
		probed = append(probed, result)
	}
	return lo.Filter(probed, failed), nil
}

func probe(ctx context.Context, options *ConnOptions, raw string) (URLFailure, error) {
	err := connectOnce(ctx, options, raw)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return URLFailure{}, ctxErr
	}
	reason, _ := Unreachable(err)
	return URLFailure{
		Host:   hostOf(raw),
		Reason: reason,
		Err:    err,
	}, nil
}

func connectOnce(ctx context.Context, options *ConnOptions, raw string, extra ...nats.Option) error {
	settings := slices.Concat(
		baseOptions(options, roleProbe, options.ConnectTimeout),
		[]nats.Option{
			nats.IgnoreDiscoveredServers(),
			nats.ErrorHandler(ignoreAsyncError),
		},
		extra,
	)
	nc, err := connectWith(ctx, raw, settings, nil)
	if err != nil {
		return err
	}
	nc.Close()
	return nil
}

func (f URLFailure) Waitable() bool {
	return f.Reason != ""
}

func failed(result URLFailure, _ int) bool {
	return result.Err != nil
}

func hostOf(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return parsed.Host
}

func payloadsFit(links []*Link) error {
	for index, link := range links {
		if maxPayload := link.NATS.MaxPayload(); !payloadFits(maxPayload) {
			return fmt.Errorf("%w: %s max_payload %d, need %d", ErrPayloadLimit, roles[index], maxPayload, PayloadNeed())
		}
	}
	return nil
}

func (c *Conn) Connected() bool {
	return c.Publish.Connected() &&
		c.Feed.Connected() &&
		c.Control.Connected()
}

func (l *Link) Connected() bool {
	return l.NATS.IsConnected()
}

func (c *Conn) Close(ctx context.Context) error {
	bounded, cancel := closeContext(ctx)
	defer cancel()
	if err := c.Publish.NATS.Drain(); err != nil {
		c.Publish.NATS.Close()
	}
	c.Feed.NATS.Close()
	c.Control.NATS.Close()
	for _, link := range c.Links() {
		if err := awaitClosed(bounded, link); err != nil {
			c.Publish.NATS.Close()
			return err
		}
	}
	return nil
}

func closeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	budget, cancelBudget := context.WithTimeout(context.WithoutCancel(ctx), CloseBudget)
	parent, bounded := ctx.Deadline()
	if !bounded {
		return budget, cancelBudget
	}
	atParent, cancelAtParent := context.WithDeadline(budget, parent)
	return atParent, func() {
		cancelAtParent()
		cancelBudget()
	}
}

func (c *Conn) Links() []*Link {
	return []*Link{
		c.Publish,
		c.Feed,
		c.Control,
	}
}

func awaitClosed(ctx context.Context, link *Link) error {
	select {
	case <-link.Closed:
		return nil
	default:
	}
	select {
	case <-link.Closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("close nats connections: %w", ctx.Err())
	}
}

func connect(ctx context.Context, options *ConnOptions, role string) (*Link, error) {
	timeout, err := serveTimeout(ctx, options)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", role, err)
	}
	link, closed := newLink(role, options.InboxPrefix)
	settings := append(baseOptions(options, role, timeout), handlers(options, link, closed)...)
	nc, err := connectWith(ctx, strings.Join(options.URLs, ","), settings, closed)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", role, err)
	}
	link.NATS = nc
	link.Identity = options.Identity
	return link, nil
}

func newLink(role, inboxPrefix string) (*Link, chan struct{}) {
	closed := make(chan struct{})
	return &Link{
		Role:   role,
		Closed: closed,
		Violations: &Violations{
			inboxPrefix: cmp.Or(inboxPrefix, defaultInboxPrefix),
		},
	}, closed
}

type dialed struct {
	nc  *nats.Conn
	err error
}

func connectWith(ctx context.Context, urls string, settings []nats.Option, closed <-chan struct{}) (*nats.Conn, error) {
	result := make(chan dialed, 1)
	go func() {
		nc, err := nats.Connect(urls, settings...)
		result <- dialed{
			nc:  nc,
			err: err,
		}
	}()
	select {
	case got := <-result:
		return got.nc, got.err
	case <-ctx.Done():
		settleLate(ctx, result, closed)
		return nil, ctx.Err()
	}
}

func settleLate(ctx context.Context, result <-chan dialed, closed <-chan struct{}) {
	if errors.Is(ctx.Err(), context.Canceled) {
		go closeLate(result)
		return
	}
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), closedCallbackWait)
	defer cancel()
	select {
	case late := <-result:
		awaitLateClose(settle, late.nc, closed)
	case <-settle.Done():
		go closeLate(result)
	}
}

func awaitLateClose(settle context.Context, nc *nats.Conn, closed <-chan struct{}) {
	if nc == nil {
		return
	}
	nc.Close()
	if closed == nil {
		return
	}
	select {
	case <-closed:
	case <-settle.Done():
	}
}

func closeLate(result <-chan dialed) {
	if late := <-result; late.nc != nil {
		late.nc.Close()
	}
}

func serveTimeout(ctx context.Context, options *ConnOptions) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	left, bounded := ctxtime.Remaining(ctx)
	if !bounded {
		return options.ConnectTimeout, nil
	}
	share := left / time.Duration(len(options.URLs))
	if share <= 0 {
		return 0, context.DeadlineExceeded
	}
	return min(options.ConnectTimeout, share), nil
}

func baseOptions(options *ConnOptions, role string, timeout time.Duration) []nats.Option {
	required := []nats.Option{
		nats.Name(options.Name + "-" + role),
		nats.ReconnectBufSize(noReconnectBuffer),
		nats.MaxReconnects(reconnectForever),
		nats.Timeout(timeout),
		nats.DrainTimeout(drainTimeout),
	}
	return slices.Concat(required, optionalSettings(options))
}

func optionalSettings(options *ConnOptions) []nats.Option {
	var settings []nats.Option
	if options.CredsFile != "" {
		settings = append(settings, nats.UserCredentials(options.CredsFile))
	}
	if options.TLSCAFile != "" {
		settings = append(settings, nats.RootCAs(options.TLSCAFile))
	}
	if options.TLSCertFile != "" {
		settings = append(settings, nats.ClientCert(options.TLSCertFile, options.TLSKeyFile))
	}
	if options.InboxPrefix != "" {
		settings = append(settings, nats.CustomInboxPrefix(options.InboxPrefix))
	}
	return settings
}

type linkEvents struct {
	link    *Link
	logger  *slog.Logger
	reprobe chan<- *Link
	closed  chan<- struct{}
}

func handlers(options *ConnOptions, link *Link, closed chan<- struct{}) []nats.Option {
	events := &linkEvents{
		link:    link,
		logger:  loggerOf(options),
		reprobe: options.Reprobe,
		closed:  closed,
	}
	return []nats.Option{
		nats.DisconnectErrHandler(events.disconnected),
		nats.ReconnectHandler(events.reconnected),
		nats.ErrorHandler(newAsyncLog(events.logger, options.Clock, link.Role, link).handle),
		nats.ClosedHandler(events.connClosed),
	}
}

func (e *linkEvents) disconnected(_ *nats.Conn, err error) {
	if err == nil {
		return
	}
	e.link.Disconnects.Add(1)
	e.logger.Warn("nats.disconnected", "connection", e.link.Role, "error", err)
}

func (e *linkEvents) reconnected(nc *nats.Conn) {
	e.link.Violations.forgetInboxDenial()
	e.link.Reconnects.Add(1)
	e.askReprobe()
	e.logger.Info("nats.reconnected", "connection", e.link.Role, "url", nc.ConnectedUrlRedacted())
}

func (e *linkEvents) askReprobe() {
	select {
	case e.reprobe <- e.link:
	default:
	}
}

func (e *linkEvents) connClosed(_ *nats.Conn) {
	e.logger.Info("nats.closed", "connection", e.link.Role)
	close(e.closed)
}

type asyncClass struct {
	warnedAt   time.Time
	suppressed uint64
}

type asyncKey struct {
	name     string
	sentinel bool
}

type asyncLog struct {
	logger  *slog.Logger
	clock   clock
	role    string
	link    *Link
	lock    sync.Mutex
	classes map[string]*asyncClass
	textual int
}

func newAsyncLog(logger *slog.Logger, clock clock, role string, link *Link) *asyncLog {
	return &asyncLog{
		logger:  logger,
		clock:   clock,
		role:    role,
		link:    link,
		classes: map[string]*asyncClass{},
	}
}

func (l *asyncLog) handle(_ *nats.Conn, _ *nats.Subscription, err error) {
	if l.link.Violations.consume(err) {
		return
	}
	total := l.link.AsyncErrors.Add(1)
	suppressed, due := l.due(asyncClassOf(err))
	if !due {
		return
	}
	l.logger.Warn("nats.error", "connection", l.role, "error", err, "suppressed", suppressed, "total", total)
}

func (l *asyncLog) due(key asyncKey) (uint64, bool) {
	l.lock.Lock()
	defer l.lock.Unlock()
	class := l.classOf(key)
	now := l.clock.Now()
	if !class.warnedAt.IsZero() && now.Sub(class.warnedAt) < asyncRepeatPeriod {
		class.suppressed++
		return 0, false
	}
	suppressed := class.suppressed
	class.warnedAt = now
	class.suppressed = 0
	return suppressed, true
}

func (l *asyncLog) classOf(key asyncKey) *asyncClass {
	if class := l.classes[key.name]; class != nil {
		return class
	}
	name := l.nameOf(key)
	class := l.classes[name]
	if class == nil {
		class = &asyncClass{}
		l.classes[name] = class
	}
	return class
}

func (l *asyncLog) nameOf(key asyncKey) string {
	if key.sentinel {
		return key.name
	}
	if l.textual >= maxAsyncClasses {
		return unclassifiedAsync
	}
	l.textual++
	return key.name
}

func asyncClassOf(err error) asyncKey {
	classes := asyncErrorClasses()
	index := slices.IndexFunc(classes, func(target error) bool {
		return errors.Is(err, target)
	})
	if index >= 0 {
		return asyncKey{
			name:     classes[index].Error(),
			sentinel: true,
		}
	}
	if failure, found := errors.AsType[*net.OpError](err); found {
		return asyncKey{
			name: asyncNetPrefix + failure.Op,
		}
	}
	return asyncKey{
		name: err.Error(),
	}
}

func asyncErrorClasses() []error {
	return []error{
		nats.ErrPermissionViolation,
		nats.ErrAuthorization,
		nats.ErrAuthExpired,
		nats.ErrAuthRevoked,
		nats.ErrAccountAuthExpired,
		nats.ErrSlowConsumer,
		nats.ErrMaxSubscriptionsExceeded,
	}
}

func ignoreAsyncError(*nats.Conn, *nats.Subscription, error) {}

func closeAll(ctx context.Context, links []*Link) error {
	for _, link := range links {
		link.NATS.Close()
	}
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), closedCallbackWait)
	defer cancel()
	for _, link := range links {
		if err := awaitClosed(settle, link); err != nil {
			return errLinksUnsettled
		}
	}
	return nil
}

func loggerOf(options *ConnOptions) *slog.Logger {
	if options.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return options.Logger
}

func payloadFits(maxPayload int64) bool {
	return maxPayload >= PayloadNeed()
}

const payloadNeedBytes = record.MaxRecordBytes + HeaderBudget

func PayloadNeed() int64 {
	return payloadNeedBytes
}
