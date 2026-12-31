package natsjs

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"
	"sync/atomic"
	"syscall"

	"github.com/nats-io/nats.go"
	"github.com/samber/lo"
)

var (
	ErrAnonymousAdmitted = errors.New("the NATS server admits a client without this identity")
	ErrPlaintextAllowed  = errors.New("the NATS server accepts plaintext clients")
	ErrIdentityNotMapped = errors.New("the NATS server did not map the client certificate to its own user")
	ErrNoSystemAccount   = errors.New("the NATS server does not answer user info")
	ErrAuthUnproven      = errors.New("prove NATS auth")
)

var (
	errUserInfoFailed  = errors.New("user info answered with an error")
	errLinkReconnected = errors.New("the link reconnected before its node was read")
	errVerdictLost     = errors.New("the server closed the connection after the TLS handshake before its verdict was read")
)

const (
	nodePrefix          = "node "
	certificateRequired = "tls: certificate required"
)

type AdmitStep string

const (
	StepAdmitted    AdmitStep = ""
	StepProveAuth   AdmitStep = "prove_auth"
	StepCheckDenied AdmitStep = "check_denied"
)

type Identity struct {
	CertificateNames []string
}

func (i Identity) CertOnly() bool {
	return len(i.CertificateNames) > 0
}

func (i Identity) Admits(nc *nats.Conn, user string) error {
	if err := serverRefusesStrangers(nc); err != nil {
		return err
	}
	if !i.CertOnly() {
		return nil
	}
	if user == "" {
		return ErrAnonymousAdmitted
	}
	if !slices.Contains(i.CertificateNames, user) {
		return fmt.Errorf("user %q, certificate names %q: %w", user, i.CertificateNames, ErrIdentityNotMapped)
	}
	return nil
}

type AuthError struct {
	At  string
	Err error
}

func (e *AuthError) Error() string {
	return e.At + ": " + e.Err.Error()
}

func (e *AuthError) Unwrap() error {
	return e.Err
}

func failedAt(at string, err error) error {
	return &AuthError{
		At:  at,
		Err: err,
	}
}

func serverRefusesStrangers(nc *nats.Conn) error {
	if !nc.AuthRequired() {
		return ErrAnonymousAdmitted
	}
	secure, err := usesTLS(nc)
	if err != nil {
		return err
	}
	if secure && !nc.TLSRequired() {
		return ErrPlaintextAllowed
	}
	return nil
}

func usesTLS(nc *nats.Conn) (bool, error) {
	_, err := nc.TLSConnectionState()
	if errors.Is(err, nats.ErrConnectionNotTLS) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read link transport: %w", err)
	}
	return true, nil
}

func ProveLink(ctx context.Context, link *Link) error {
	user, err := userOf(ctx, link)
	if err != nil {
		return err
	}
	return link.Identity.Admits(link.NATS, user)
}

func userOf(ctx context.Context, link *Link) (string, error) {
	if !link.Identity.CertOnly() {
		return "", nil
	}
	data, err := requestUserInfo(ctx, link)
	if err != nil {
		return "", err
	}
	return userFrom(data)
}

func requestUserInfo(ctx context.Context, link *Link) ([]byte, error) {
	reply, err := link.NATS.RequestWithContext(ctx, UserInfoSubject, nil)
	if errors.Is(err, nats.ErrNoResponders) {
		return nil, fmt.Errorf("request %s: %w", UserInfoSubject, ErrNoSystemAccount)
	}
	if err != nil {
		return nil, fmt.Errorf("request %s: %w", UserInfoSubject, errors.Join(err, link.Violations.inboxDenial()))
	}
	return reply.Data, nil
}

func userFrom(data []byte) (string, error) {
	info, err := decodeUserInfo(data)
	if err != nil {
		return "", err
	}
	return info.Data.User, nil
}

func decodeUserInfo(data []byte) (userInfo, error) {
	var info userInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return userInfo{}, fmt.Errorf("decode %s: %w", UserInfoSubject, err)
	}
	if info.Error != nil {
		return userInfo{}, fmt.Errorf("%s code %d: %w", UserInfoSubject, info.Error.Code, errUserInfoFailed)
	}
	return info, nil
}

func DialChecked(ctx context.Context, settings ConnSettings, guards func(ProbeScope) []ProbeTarget) (*Conn, error) {
	conn, err := Dial(ctx, settings)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", cmp.Or(ctx.Err(), err))
	}
	if _, err := Admit(ctx, conn, settings, guards, []*Link{conn.Control}); err != nil {
		return nil, errors.Join(err, discard(ctx, conn.Links()))
	}
	return conn, nil
}

func Admit(
	ctx context.Context,
	conn *Conn,
	settings ConnSettings,
	guards func(ProbeScope) []ProbeTarget,
	links []*Link,
) (AdmitStep, error) {
	if err := ProveAuth(ctx, conn, settings); err != nil {
		return StepProveAuth, err
	}
	for _, link := range links {
		if err := CheckDenied(ctx, link, guards); err != nil {
			return StepCheckDenied, err
		}
	}
	return StepAdmitted, nil
}

func ProveAuth(ctx context.Context, conn *Conn, settings ConnSettings) error {
	options, err := settings.admitted()
	if err != nil {
		return err
	}
	if err := proveAuth(ctx, conn, options); err != nil {
		return fmt.Errorf("%w: %w", ErrAuthUnproven, cmp.Or(ctx.Err(), err))
	}
	return nil
}

func proveAuth(ctx context.Context, conn *Conn, options *settled) error {
	if err := proveLinks(ctx, conn.Links()); err != nil {
		return err
	}
	if err := strippedOnReachedNodes(ctx, conn.Links(), options); err != nil {
		return err
	}
	return strippedOnURLs(ctx, options)
}

func proveLinks(ctx context.Context, links []*Link) error {
	for _, link := range links {
		if err := proveWithin(ctx, link); err != nil {
			return failedAt(link.Role, err)
		}
	}
	return nil
}

func proveWithin(ctx context.Context, link *Link) error {
	budget, cancel := context.WithTimeout(ctx, ProbeBudget)
	defer cancel()
	return ProveLink(budget, link)
}

type reachedNode struct {
	url        string
	serverName string
	secure     bool
}

func strippedOnReachedNodes(ctx context.Context, links []*Link, options *settled) error {
	nodes, err := reachedNodes(links)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if err := refusesWithoutIdentity(ctx, options, node); err != nil {
			return failedAt(nodePrefix+node.url, err)
		}
	}
	return nil
}

func reachedNodes(links []*Link) ([]reachedNode, error) {
	nodes := make([]reachedNode, 0, len(links))
	for _, link := range links {
		node, err := reachedNodeOf(link.NATS)
		if err != nil {
			return nil, failedAt(link.Role, err)
		}
		if slices.Contains(nodes, node) {
			continue
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func reachedNodeOf(nc *nats.Conn) (reachedNode, error) {
	if reconnected(nc) {
		return reachedNode{}, errLinkReconnected
	}
	node, err := nodeOf(nc)
	if err != nil {
		return reachedNode{}, err
	}
	if reconnected(nc) {
		return reachedNode{}, errLinkReconnected
	}
	return node, nil
}

func reconnected(nc *nats.Conn) bool {
	return nc.Stats().Reconnects > 0
}

func nodeOf(nc *nats.Conn) (reachedNode, error) {
	address := nc.ConnectedAddr()
	if address == "" {
		return reachedNode{}, fmt.Errorf("reached node: %w", nats.ErrDisconnected)
	}
	configured, err := url.Parse(nc.ConnectedUrlRedacted())
	if err != nil {
		return reachedNode{}, fmt.Errorf("parse connected url: %w", err)
	}
	secure, err := usesTLS(nc)
	if err != nil {
		return reachedNode{}, err
	}
	node := &url.URL{
		Scheme: string(plainScheme),
		Host:   address,
	}
	return reachedNode{
		url:        node.String(),
		serverName: configured.Hostname(),
		secure:     secure,
	}, nil
}

func (n reachedNode) settings(reached *atomic.Bool) []nats.Option {
	if !n.secure {
		return nil
	}
	return []nats.Option{
		nats.Secure(&tls.Config{
			ServerName: n.serverName,
			MinVersion: tls.VersionTLS13,
			VerifyConnection: func(tls.ConnectionState) error {
				reached.Store(true)
				return nil
			},
		}),
	}
}

func strippedOnURLs(ctx context.Context, options *settled) error {
	for _, raw := range options.URLs {
		node := reachedNode{
			url:    raw,
			secure: options.Identity.CertOnly(),
		}
		if err := refusesWithoutIdentity(ctx, options, node); err != nil {
			return failedAt(hostOf(raw), err)
		}
	}
	return nil
}

func refusesWithoutIdentity(ctx context.Context, options *settled, node reachedNode) error {
	err := strippedDial(ctx, options, node)
	if !errors.Is(err, errVerdictLost) {
		return err
	}
	if probeErr := certlessVerdict(ctx, options, node); probeErr != nil {
		return errors.Join(err, probeErr)
	}
	return nil
}

func strippedDial(ctx context.Context, options *settled, node reachedNode) error {
	var reached atomic.Bool
	err := connectOnce(ctx, new(withoutIdentity(options)), node.url, node.settings(&reached)...)
	if err == nil {
		return ErrAnonymousAdmitted
	}
	if ctx.Err() != nil {
		return fmt.Errorf("dial without identity: %w", err)
	}
	return strippedVerdict(options, err, reached.Load())
}

func strippedVerdict(options *settled, err error, reached bool) error {
	if refused(options, err, reached) {
		return nil
	}
	if reached && options.CredsFile == "" && verdictLost(err) {
		return fmt.Errorf("dial without identity: %w", errors.Join(errVerdictLost, err))
	}
	return fmt.Errorf("dial without identity: %w", err)
}

func verdictLost(err error) bool {
	closed := errors.Is(err, io.EOF) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
	return errors.Is(err, nats.ErrTLS) && closed
}

func withoutIdentity(options *settled) settled {
	bare := *options
	if options.CredsFile != "" {
		bare.CredsFile = ""
		return bare
	}
	bare.TLSCertFile = ""
	bare.TLSKeyFile = ""
	return bare
}

func refused(options *settled, err error, reached bool) bool {
	if options.CredsFile != "" {
		return errors.Is(err, nats.ErrAuthorization)
	}
	return reached && (errors.Is(err, nats.ErrAuthorization) || demandsACertificate(err))
}

func demandsACertificate(err error) bool {
	op, ok := errors.AsType[*net.OpError](err)
	return ok && op.Err.Error() == certificateRequired
}

func CertificateNames(cert *x509.Certificate) []string {
	return slices.Concat(
		cert.EmailAddresses,
		cert.DNSNames,
		lo.Map(cert.URIs, func(uri *url.URL, _ int) string {
			return uri.String()
		}),
		[]string{cert.Subject.ToRDNSequence().String()},
	)
}
