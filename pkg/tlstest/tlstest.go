package tlstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	authorityName     = "test CA"
	authorityFile     = "ca.pem"
	certificateSuffix = ".pem"
	keySuffix         = "-key.pem"
	pemCertificate    = "CERTIFICATE"
	pemPrivateKey     = "PRIVATE KEY"
	secretFileMode    = 0o600
	firstValidYear    = 2000
	lastValidYear     = 2100
	serialBits        = 128
	loopbackV4        = "127.0.0.1"
	loopbackV6        = "::1"
	localHostName     = "localhost"
	garbageFile       = "garbage.pem"
	garbageBytes      = "not a pem block"
)

type Authority struct {
	Certificate *x509.Certificate
	Key         *ecdsa.PrivateKey
	CAFile      string
}

type Request struct {
	Subject  pkix.Name
	Usage    x509.ExtKeyUsage
	DNSNames []string
	IPs      []net.IP
	Emails   []string
	URIs     []*url.URL
}

type Issued struct {
	CertFile string
	KeyFile  string
}

func NewAuthority(tb testing.TB) *Authority {
	tb.Helper()
	key := newKey(tb)
	template := certificateTemplate(tb, authorityName)
	template.KeyUsage = x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature
	template.BasicConstraintsValid = true
	template.IsCA = true
	der := createCertificate(tb, template, template, key, key)
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		tb.Fatalf("parse the CA: %v", err)
	}
	return &Authority{
		Certificate: parsed,
		Key:         key,
		CAFile:      writePEM(tb, filepath.Join(tb.TempDir(), authorityFile), pemCertificate, der),
	}
}

func (a *Authority) Pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.Certificate)
	return pool
}

func (a *Authority) Issue(tb testing.TB, name string, usage x509.ExtKeyUsage) Issued {
	tb.Helper()
	return a.IssueFor(tb, Request{
		Subject: pkix.Name{
			CommonName: name,
		},
		Usage:    usage,
		DNSNames: []string{localHostName},
		IPs:      []net.IP{net.ParseIP(loopbackV4), net.ParseIP(loopbackV6)},
	})
}

func (a *Authority) IssueFor(tb testing.TB, request Request) Issued {
	tb.Helper()
	name := request.Subject.CommonName
	key := newKey(tb)
	template := certificateTemplate(tb, name)
	template.Subject = request.Subject
	template.KeyUsage = x509.KeyUsageDigitalSignature
	template.ExtKeyUsage = []x509.ExtKeyUsage{request.Usage}
	template.DNSNames = request.DNSNames
	template.IPAddresses = request.IPs
	template.EmailAddresses = request.Emails
	template.URIs = request.URIs
	der := createCertificate(tb, template, a.Certificate, key, a.Key)
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		tb.Fatalf("encode the key of %s: %v", name, err)
	}
	directory := tb.TempDir()
	return Issued{
		CertFile: writePEM(tb, filepath.Join(directory, name+certificateSuffix), pemCertificate, der),
		KeyFile:  writePEM(tb, filepath.Join(directory, name+keySuffix), pemPrivateKey, encodedKey),
	}
}

func newKey(tb testing.TB) *ecdsa.PrivateKey {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("key: %v", err)
	}
	return key
}

func certificateTemplate(tb testing.TB, name string) *x509.Certificate {
	tb.Helper()
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), serialBits))
	if err != nil {
		tb.Fatalf("serial: %v", err)
	}
	return &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: name,
		},
		NotBefore: time.Date(firstValidYear, time.January, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:  time.Date(lastValidYear, time.January, 1, 0, 0, 0, 0, time.UTC),
	}
}

func createCertificate(
	tb testing.TB,
	template *x509.Certificate,
	parent *x509.Certificate,
	key *ecdsa.PrivateKey,
	signer *ecdsa.PrivateKey,
) []byte {
	tb.Helper()
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		tb.Fatalf("certificate %s: %v", template.Subject.CommonName, err)
	}
	return der
}

func writePEM(tb testing.TB, path, kind string, der []byte) string {
	tb.Helper()
	encoded := pem.EncodeToMemory(&pem.Block{
		Type:  kind,
		Bytes: der,
	})
	if err := os.WriteFile(path, encoded, secretFileMode); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
	return path
}

func GarbagePEM(tb testing.TB) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), garbageFile)
	if err := os.WriteFile(path, []byte(garbageBytes), secretFileMode); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
	return path
}
