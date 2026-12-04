package natsjs

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"

	"github.com/nats-io/nats.go"
)

const (
	defaultClientPort = "4222"
	infoLineLimit     = 64 << 10
)

var (
	errNoInfo         = errors.New("the server did not open with INFO")
	errInfoOverrun    = errors.New("the server sent more than its INFO line before the TLS handshake")
	errCertlessReply  = errors.New("the server answered a certless client without a certificate_required alert")
	errInfoUnreadable = errors.New("the server INFO line is not JSON")
)

type serverInfo struct {
	TLSRequired bool `json:"tls_required"`
}

var infoPrefix = []byte("INFO ")

func certlessVerdict(ctx context.Context, options *ConnOptions, node reachedNode) error {
	budget, cancel := context.WithTimeout(ctx, options.ConnectTimeout)
	defer cancel()
	target, err := url.Parse(node.url)
	if err != nil {
		return fmt.Errorf("parse %s: %w", hostOf(node.url), err)
	}
	address := net.JoinHostPort(target.Hostname(), cmp.Or(target.Port(), defaultClientPort))
	conn, err := new(net.Dialer).DialContext(budget, "tcp", address)
	if err != nil {
		return fmt.Errorf("dial %s: %w", address, err)
	}
	config, err := certlessConfig(options, cmp.Or(node.serverName, target.Hostname()))
	if err != nil {
		return errors.Join(err, conn.Close())
	}
	return errors.Join(awaitAlert(budget, conn, config), conn.Close())
}

func awaitAlert(ctx context.Context, conn net.Conn, config *tls.Config) error {
	if err := boundBy(ctx, conn); err != nil {
		return err
	}
	if err := readInfo(conn); err != nil {
		return err
	}
	session := tls.Client(conn, config)
	if err := session.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("certless handshake: %w", err)
	}
	_, err := session.Read(make([]byte, 1))
	if demandsACertificate(err) {
		return nil
	}
	return fmt.Errorf("read after the certless handshake: %w", cmp.Or(err, errCertlessReply))
}

func boundBy(ctx context.Context, conn net.Conn) error {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return nil
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("bound the certless probe: %w", err)
	}
	return nil
}

func readInfo(conn net.Conn) error {
	reader := bufio.NewReaderSize(conn, infoLineLimit)
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return fmt.Errorf("read INFO: %w", err)
	}
	if !bytes.HasPrefix(line, infoPrefix) {
		return errNoInfo
	}
	if reader.Buffered() > 0 {
		return errInfoOverrun
	}
	return requiresTLS(line[len(infoPrefix):])
}

func requiresTLS(body []byte) error {
	var info serverInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return fmt.Errorf("decode INFO: %w", errors.Join(errInfoUnreadable, err))
	}
	if !info.TLSRequired {
		return ErrPlaintextAllowed
	}
	return nil
}

func certlessConfig(options *ConnOptions, serverName string) (*tls.Config, error) {
	roots, err := rootsOf(options.TLSCAFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		ServerName: serverName,
		RootCAs:    roots,
		MinVersion: tls.VersionTLS13,
	}, nil
}

func rootsOf(file string) (*x509.CertPool, error) {
	if file == "" {
		return systemRoots()
	}
	var loaded nats.Options
	if err := nats.RootCAs(file)(&loaded); err != nil {
		return nil, fmt.Errorf("load the CA file: %w", err)
	}
	pool, err := loaded.RootCAsCB()
	if err != nil {
		return nil, fmt.Errorf("load the CA file: %w", err)
	}
	return pool, nil
}

func systemRoots() (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("system roots: %w", err)
	}
	return pool, nil
}
