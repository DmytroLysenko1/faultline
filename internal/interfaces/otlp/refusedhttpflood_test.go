package otlp_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	refusedHTTPFloodEnv        = "REFUSED_HTTP_FLOOD"
	refusedHTTPFloodClientTest = "-test.run=^TestARefusedHTTPFloodClient$"
	httpFloodWorkers           = 640
	httpFloodMinConnections    = 500
	httpFloodPinnedBodyBytes   = 1 << 10
	httpFloodLargeHeaderBytes  = 24 << 10
	httpFloodLogsPath          = "/v1/logs"
	httpFloodServerTarget      = "*"
	unanswered                 = 0
)

type httpFloodRequest struct {
	Method      string
	Target      string
	Token       string
	HeaderBytes int
	BodyBytes   int
}

type httpFloodAttack struct {
	Name           string
	Request        httpFloodRequest
	MaxConnections []int
	SlotsTaken     bool
	Held           bool
	PlainAnswer    int
	SecureAnswer   int
	Answered       bool
	Connections    func(stats connlimit.Stats) uint64
}

type httpFloodRow struct {
	Attack         *httpFloodAttack
	MaxConnections int
	Secure         bool
}

type httpFloodPlan struct {
	Address  string
	CAFile   string
	Request  httpFloodRequest
	Holders  int
	Answer   int
	Answered bool
}

type httpFloodServer struct {
	address  string
	caFile   string
	listener *connlimit.Listener
	peak     connlimit.Stats
}

func exportFlood(headerBytes int) httpFloodRequest {
	return httpFloodRequest{
		Method:      http.MethodPost,
		Target:      otlptest.TracesPath,
		Token:       otlptest.TokenOf(tokenOfA),
		HeaderBytes: headerBytes,
		BodyBytes:   refusedFloodBodyBytes,
	}
}

func pinnedFlood(method, target, token string) httpFloodRequest {
	return httpFloodRequest{
		Method:    method,
		Target:    target,
		Token:     token,
		BodyBytes: httpFloodPinnedBodyBytes,
	}
}

func evictedUnauthenticated(stats connlimit.Stats) uint64 {
	return stats.EvictedUnauthenticated
}

func refusedConnections(stats connlimit.Stats) uint64 {
	return stats.Refused
}

func acceptedConnections(stats connlimit.Stats) uint64 {
	return stats.Accepted
}

func churnAttack(name string, headerBytes int) *httpFloodAttack {
	return &httpFloodAttack{
		Name:           "churn, " + name,
		Request:        exportFlood(headerBytes),
		MaxConnections: []int{otlp.DefaultAllMaxConnections, otlp.DefaultMaxConnections},
		SlotsTaken:     true,
		PlainAnswer:    http.StatusTooManyRequests,
		SecureAnswer:   http.StatusTooManyRequests,
		Answered:       true,
		Connections:    evictedUnauthenticated,
	}
}

func oversizedChurn() *httpFloodAttack {
	attack := churnAttack("24 KiB header", httpFloodLargeHeaderBytes)
	attack.PlainAnswer = unanswered
	attack.SecureAnswer = http.StatusBadRequest
	attack.Answered = false
	attack.Connections = acceptedConnections
	return attack
}

func pinAttack(name string, request httpFloodRequest, answer int) *httpFloodAttack {
	return &httpFloodAttack{
		Name:           "pin, " + name,
		Request:        request,
		MaxConnections: []int{otlp.DefaultAllMaxConnections},
		PlainAnswer:    answer,
		SecureAnswer:   answer,
		Answered:       true,
		Connections:    acceptedConnections,
	}
}

func httpFloodAttacks() []*httpFloodAttack {
	floodToken := otlptest.TokenOf(tokenOfA)
	return []*httpFloodAttack{
		churnAttack("no header", 0),
		churnAttack("15 KiB header", refusedFloodHeaderBytes),
		oversizedChurn(),
		{
			Name:           "hold",
			Request:        exportFlood(0),
			MaxConnections: []int{otlp.DefaultAllMaxConnections, otlp.DefaultMaxConnections},
			Held:           true,
			Connections:    refusedConnections,
		},
		pinAttack("401", pinnedFlood(http.MethodPost, otlptest.TracesPath, ""), http.StatusUnauthorized),
		pinAttack("404", pinnedFlood(http.MethodPost, httpFloodLogsPath, floodToken), http.StatusNotFound),
		pinAttack("405", pinnedFlood(http.MethodPut, otlptest.TracesPath, floodToken), http.StatusMethodNotAllowed),
		pinAttack("OPTIONS *", pinnedFlood(http.MethodOptions, httpFloodServerTarget, floodToken), http.StatusNotFound),
	}
}

func httpFloodRows() []httpFloodRow {
	var rows []httpFloodRow
	for _, attack := range httpFloodAttacks() {
		for _, maxConnections := range attack.MaxConnections {
			for _, secure := range []bool{false, true} {
				rows = append(rows, httpFloodRow{
					Attack:         attack,
					MaxConnections: maxConnections,
					Secure:         secure,
				})
			}
		}
	}
	return rows
}

func (r httpFloodRow) String() string {
	return fmt.Sprintf("%s, %d connections, TLS %t", r.Attack.Name, r.MaxConnections, r.Secure)
}

func (r httpFloodRow) plan(server *httpFloodServer) httpFloodPlan {
	plan := httpFloodPlan{
		Address:  server.address,
		CAFile:   server.caFile,
		Request:  r.Attack.Request,
		Answer:   r.Attack.PlainAnswer,
		Answered: r.Attack.Answered,
	}
	if r.Secure {
		plan.Answer = r.Attack.SecureAnswer
	}
	if r.Attack.Held {
		plan.Holders = r.MaxConnections
	}
	return plan
}

func TestARefusedHTTPFloodStaysWithinTheConnectionsBudget(t *testing.T) {
	refusedFloodGated(t)
	for _, row := range httpFloodRows() {
		t.Run(row.String(), func(t *testing.T) {
			retained := otlp.ConnectionLimits(row.MaxConnections).RetainedConnections()
			bound := int64(retained) * otlp.HTTPRefusedConnectionBytes
			if budget := otlp.HTTPConnectionsHeapBytes(row.MaxConnections); bound > budget {
				t.Fatalf("the bound of %d bytes is over the connections budget of %d", bound, budget)
			}
			for run := range refusedFloodRuns {
				t.Run(fmt.Sprintf("run %d", run+1), func(t *testing.T) {
					grown := refusedHTTPFloodPeak(t, row)
					if grown > bound {
						t.Errorf("%s, run %d: live heap %.2f MiB over the base, bound %.2f MiB",
							row, run+1, inMiB(grown), inMiB(bound))
					}
					t.Logf("%s, run %d: live heap %.2f MiB over the base, bound %.2f MiB",
						row, run+1, inMiB(grown), inMiB(bound))
				})
			}
		})
	}
}

func refusedHTTPFloodPeak(t *testing.T, row httpFloodRow) int64 {
	t.Helper()
	server := startHTTPFloodServer(t, row)
	base := heaptest.InUse()
	client, output := startHTTPFloodClient(t, row.plan(server))
	peak, err := peakOverPauses(client, server.counters)
	if err != nil {
		t.Fatalf("the flood client process: %v\n%s", err, output.String())
	}
	stats := server.listener.Stats()
	if connections := row.Attack.Connections(stats); connections < httpFloodMinConnections {
		t.Errorf("the flood reached %d connections, want at least %d: %+v", connections, httpFloodMinConnections, stats)
	}
	if server.peak.Open > row.MaxConnections || server.peak.Unreleased > row.MaxConnections {
		t.Errorf("at most %d connections open and %d unreleased, want at most %d of each",
			server.peak.Open, server.peak.Unreleased, row.MaxConnections)
	}
	t.Logf("connections %+v, peak open %d, peak unreleased %d\n%s",
		stats, server.peak.Open, server.peak.Unreleased, output.String())
	return peak - base
}

func startHTTPFloodServer(t *testing.T, row httpFloodRow) *httpFloodServer {
	t.Helper()
	inner := porttest.Listen(t)
	settings := otlp.DefaultOptions(slog.New(slog.DiscardHandler), clock.System{})
	gate := frozenGate(t, otlp.MaxRequestsPerSecond)
	if row.Attack.SlotsTaken {
		slotsTaken(t, gate)
	}
	server := &httpFloodServer{
		address:  inner.Addr().String(),
		listener: otlptest.Limited(t, inner, otlp.ConnectionLimits(row.MaxConnections), clock.System{}),
	}
	guards := otlp.Guards{
		Tap:       otlp.NewTap(otlptest.AuthenticatorFunc(otlptest.AdmitAsItsID), settings),
		Admission: gate,
		GRPC:      unlimited(t, otlptest.ListenInMemory(bufferBytes)),
		HTTP:      server.listener,
	}
	if row.Secure {
		guards.Certificate, server.caFile = httpFloodCertificate(t)
	}
	serveGuarded(t, returning(ingest.AcceptResult{}, nil), guards, settings)
	return server
}

func httpFloodCertificate(t *testing.T) (*tls.Certificate, string) {
	t.Helper()
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	certificate, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load the server pair: %v", err)
	}
	return &certificate, authority.CAFile
}

func (s *httpFloodServer) counters() connlimit.Stats {
	stats := s.listener.Stats()
	s.peak.Open = max(s.peak.Open, stats.Open)
	s.peak.Unreleased = max(s.peak.Unreleased, stats.Unreleased)
	return stats
}

func startHTTPFloodClient(t *testing.T, plan httpFloodPlan) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("encode the flood plan: %v", err)
	}
	return startFloodClient(t, refusedHTTPFloodClientTest, refusedHTTPFloodEnv+"="+string(encoded))
}

func TestARefusedHTTPFloodClient(t *testing.T) {
	encoded := os.Getenv(refusedHTTPFloodEnv)
	if encoded == "" {
		t.Skip("runs only as the client process of TestARefusedHTTPFloodStaysWithinTheConnectionsBudget")
	}
	var plan httpFloodPlan
	if err := json.Unmarshal([]byte(encoded), &plan); err != nil {
		t.Fatalf("decode the flood plan %q: %v", encoded, err)
	}
	attacker := newHTTPAttacker(t, plan)
	if plan.Holders == 0 {
		attacker.probe(t)
	}
	holders := attacker.hold(t)
	answers := attacker.flood(t.Context())
	for _, holder := range holders {
		holder.export(t, "after the flood")
	}
	if plan.Answered && answers[plan.Answer] == 0 {
		t.Errorf("no request of the flood was answered %d: %v", plan.Answer, answers)
	}
	t.Logf("%d holders served before and after the flood, answers %v", len(holders), answers)
}

type httpAttacker struct {
	plan     httpFloodPlan
	security *tls.Config
	request  []byte
}

func newHTTPAttacker(t *testing.T, plan httpFloodPlan) httpAttacker {
	t.Helper()
	attacker := httpAttacker{
		plan:    plan,
		request: plan.Request.wire(refusedFloodBodyBytes, make([]byte, plan.Request.BodyBytes)),
	}
	if plan.CAFile != "" {
		attacker.security = trustingTLS(t, plan.CAFile)
	}
	return attacker
}

func trustingTLS(t *testing.T, caFile string) *tls.Config {
	t.Helper()
	authority, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatalf("read the authority of the server: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(authority) {
		t.Fatalf("no certificate in %s", caFile)
	}
	return &tls.Config{
		RootCAs:    pool,
		ServerName: porttest.LoopbackHost,
		MinVersion: tls.VersionTLS13,
	}
}

func (r httpFloodRequest) wire(declaredBytes int, body []byte) []byte {
	head := &bytes.Buffer{}
	fmt.Fprintf(head, "%s %s HTTP/1.1\r\nHost: %s\r\n", r.Method, r.Target, porttest.LoopbackHost)
	fmt.Fprintf(head, "Content-Type: application/x-protobuf\r\nContent-Length: %d\r\n", declaredBytes)
	if r.Token != "" {
		fmt.Fprintf(head, "Authorization: Bearer %s\r\n", r.Token)
	}
	if r.HeaderBytes > 0 {
		fmt.Fprintf(head, "%s: %s\r\n", refusedFloodPadKey, strings.Repeat(refusedFloodPadLetter, r.HeaderBytes))
	}
	head.WriteString("\r\n")
	return append(head.Bytes(), body...)
}

func issuedToken(t *testing.T) string {
	t.Helper()
	token, _, err := credential.Generate(rand.Reader, tenanttest.Tenant, time.Now())
	if err != nil {
		t.Fatalf("generate the token of a holder: %v", err)
	}
	return credential.Reveal(token)
}

func (a httpAttacker) probe(t *testing.T) {
	t.Helper()
	answer, err := a.attack(t.Context())
	if answer != a.plan.Answer {
		t.Errorf("the request of the flood, sent alone: answer %d, error %v, want %d", answer, err, a.plan.Answer)
	}
}

func (a httpAttacker) hold(t *testing.T) []*httpHolder {
	t.Helper()
	body, err := requestOf(1).MarshalProto()
	if err != nil {
		t.Fatalf("encode the export of a holder: %v", err)
	}
	holders := make([]*httpHolder, 0, a.plan.Holders)
	for index := range a.plan.Holders {
		conn := a.connected(t)
		holder := &httpHolder{
			index:   index,
			conn:    conn,
			reader:  bufio.NewReader(conn),
			request: pinnedFlood(http.MethodPost, otlptest.TracesPath, issuedToken(t)).wire(len(body), body),
		}
		holder.export(t, "before the flood")
		holders = append(holders, holder)
	}
	return holders
}

func (a httpAttacker) connected(t *testing.T) net.Conn {
	t.Helper()
	conn, err := a.dial(t.Context())
	if err != nil {
		t.Fatalf("connect a holder: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close a holder: %v", err)
		}
	})
	return conn
}

func (a httpAttacker) dial(ctx context.Context) (net.Conn, error) {
	dialer := net.Dialer{
		Timeout: refusedFloodCallTimeout,
	}
	conn, err := dialer.DialContext(ctx, porttest.Network, a.plan.Address)
	if err != nil {
		return nil, fmt.Errorf("dial the flooded server: %w", err)
	}
	if a.security == nil {
		return conn, nil
	}
	return tls.Client(conn, a.security), nil
}

func (a httpAttacker) flood(ctx context.Context) map[int]int {
	var lock sync.Mutex
	answers := map[int]int{}
	until := time.Now().Add(refusedFloodFor)
	var workers sync.WaitGroup
	for range httpFloodWorkers {
		workers.Go(func() {
			for time.Now().Before(until) {
				answer, err := a.attack(ctx)
				if err != nil {
					answer = unanswered
				}
				lock.Lock()
				answers[answer]++
				lock.Unlock()
			}
		})
	}
	workers.Wait()
	return answers
}

func (a httpAttacker) attack(ctx context.Context) (int, error) {
	conn, err := a.dial(ctx)
	if err != nil {
		return unanswered, err
	}
	answer, err := exchangeHTTP(conn, bufio.NewReader(conn), a.request)
	return answer, errors.Join(err, conn.Close())
}

type httpHolder struct {
	index   int
	conn    net.Conn
	reader  *bufio.Reader
	request []byte
}

func (h *httpHolder) export(t *testing.T, moment string) {
	t.Helper()
	answer, err := exchangeHTTP(h.conn, h.reader, h.request)
	if err != nil || answer != http.StatusOK {
		t.Errorf("holder %d %s: answer %d, error %v, want %d", h.index, moment, answer, err, http.StatusOK)
	}
}

func exchangeHTTP(conn net.Conn, reader *bufio.Reader, request []byte) (int, error) {
	if err := conn.SetDeadline(time.Now().Add(refusedFloodCallTimeout)); err != nil {
		return unanswered, fmt.Errorf("bound the exchange: %w", err)
	}
	_, writeErr := conn.Write(request)
	response, err := http.ReadResponse(reader, nil)
	if err != nil {
		return unanswered, fmt.Errorf("read the answer: %w", errors.Join(writeErr, err))
	}
	_, err = io.Copy(io.Discard, response.Body)
	return response.StatusCode, errors.Join(err, response.Body.Close())
}
