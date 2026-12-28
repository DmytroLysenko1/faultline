package otlp

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
)

type recordKind byte

type keyUpdateRequest byte

const (
	updateNotRequested keyUpdateRequest = 0
	updateRequested    keyUpdateRequest = 1
)

const (
	handshakeRecord recordKind = 22
	dataRecord      recordKind = 23
)

const (
	maxRecordPayloadBytes = 16 << 10

	clientHelloMessage    = 1
	certificateMessage    = 11
	keyUpdateMessage      = 24
	keyUpdateBodyBytes    = 1
	maxClientHelloBytes   = 60_000
	maxCertificateBytes   = 256 << 10
	messagePartBytes      = 4 << 10
	messageHeaderBytes    = 4
	recordHeaderBytes     = 5
	recordLengthBytes     = 2
	alertBytes            = 2
	messageLengthBits     = 24
	legacyRecordMajor     = 3
	legacyRecordMinor     = 3
	clientTrafficSecret   = "CLIENT_TRAFFIC_SECRET_0"
	labelPrefix           = "tls13 "
	keyLabel              = "key"
	nonceLabel            = "iv"
	nextSecretLabel       = "traffic upd"
	trafficKeyBytes       = 16
	trafficNonceBytes     = 12
	sequenceBytes         = 8
	recordOverheadBytes   = 17
	expectedTrafficCipher = tls.TLS_AES_128_GCM_SHA256
	helloRandomBytes      = 32
	ticketAgeBytes        = 4
	keyShareBytes         = 32
	keyShareByte          = 9
	groupsExtension       = 10
	signaturesExtension   = 13
	paddingExtension      = 21
	preSharedKeyExtension = 41
	versionsExtension     = 43
	keyShareExtension     = 51
)

type recordConn struct {
	*tls.Conn
	t        *testing.T
	secret   []byte
	sealer   cipher.AEAD
	nonce    []byte
	sequence uint64
}

func dialRecords(t *testing.T, conn net.Conn, trusting *tls.Config) *recordConn {
	t.Helper()
	var keys bytes.Buffer
	config := trusting.Clone()
	config.KeyLogWriter = &keys
	client := tls.Client(conn, config)
	if err := client.HandshakeContext(t.Context()); err != nil {
		t.Fatalf("handshake of the record client: %v", err)
	}
	if suite := client.ConnectionState().CipherSuite; suite != expectedTrafficCipher {
		t.Fatalf("the record client cannot seal %s", tls.CipherSuiteName(suite))
	}
	records := &recordConn{
		Conn: client,
		t:    t,
	}
	records.use(loggedSecret(t, keys.String()))
	return records
}

func (c *recordConn) Write(payload []byte) (int, error) {
	if _, err := c.NetConn().Write(c.seal(dataRecord, payload)); err != nil {
		return 0, fmt.Errorf("write sealed records: %w", err)
	}
	return len(payload), nil
}

func (c *recordConn) Close() error {
	if err := c.NetConn().Close(); err != nil {
		return fmt.Errorf("close under the records: %w", err)
	}
	return nil
}

func (c *recordConn) seal(kind recordKind, payload []byte) []byte {
	var sealed []byte
	for part := range slices.Chunk(payload, maxRecordPayloadBytes) {
		sealed = append(sealed, c.record(kind, part)...)
	}
	return sealed
}

func (c *recordConn) sealKeyUpdate(request keyUpdateRequest) []byte {
	sealed := c.seal(handshakeRecord, append(messageHeader(keyUpdateMessage, keyUpdateBodyBytes), byte(request)))
	c.use(expand(c.t, c.secret, nextSecretLabel, sha256.Size))
	return sealed
}

func (c *recordConn) writeUnfinishedCertificate(size int) error {
	part := messageHeader(certificateMessage, maxCertificateBytes)
	filler := make([]byte, messagePartBytes)
	for sent := 0; sent < size; sent += len(part) {
		if sent > 0 {
			part = filler[:min(len(filler), size-sent)]
		}
		if _, err := c.NetConn().Write(c.seal(handshakeRecord, part)); err != nil {
			return fmt.Errorf("write an unfinished message: %w", err)
		}
	}
	return nil
}

func unfinishedClientHello(sent int) []byte {
	message := append(messageHeader(clientHelloMessage, maxClientHelloBytes), make([]byte, sent-messageHeaderBytes)...)
	var stream []byte
	for part := range slices.Chunk(message, maxRecordPayloadBytes) {
		stream = append(stream, recordHeader(handshakeRecord, len(part))...)
		stream = append(stream, part...)
	}
	return stream
}

func sized(content []byte) []byte {
	return append(binary.BigEndian.AppendUint16(nil, uint16(len(content))), content...)
}

func helloExtension(kind uint16, content []byte) []byte {
	return append(binary.BigEndian.AppendUint16(nil, kind), sized(content)...)
}

func helloOfBinders(binders, paddingBytes int) []byte {
	identity := append(sized([]byte{1}), make([]byte, ticketAgeBytes)...)
	share := append(binary.BigEndian.AppendUint16(nil, uint16(tls.X25519)), sized(bytes.Repeat([]byte{keyShareByte}, keyShareBytes))...)
	extensions := slices.Concat(
		helloExtension(versionsExtension, append([]byte{2}, binary.BigEndian.AppendUint16(nil, tls.VersionTLS13)...)),
		helloExtension(groupsExtension, sized(binary.BigEndian.AppendUint16(nil, uint16(tls.X25519)))),
		helloExtension(signaturesExtension, sized(binary.BigEndian.AppendUint16(nil, uint16(tls.ECDSAWithP256AndSHA256)))),
		helloExtension(keyShareExtension, sized(share)),
		helloExtension(paddingExtension, make([]byte, paddingBytes)),
		helloExtension(preSharedKeyExtension, append(sized(identity), sized(bytes.Repeat([]byte{1, 1}, binders))...)),
	)
	hello := slices.Concat(
		binary.BigEndian.AppendUint16(nil, tls.VersionTLS12),
		make([]byte, helloRandomBytes+1),
		sized(binary.BigEndian.AppendUint16(nil, expectedTrafficCipher)),
		[]byte{1, 0},
		sized(extensions),
	)
	message := append(messageHeader(clientHelloMessage, len(hello)), hello...)
	return append(recordHeader(handshakeRecord, len(message)), message...)
}

func recordHeader(kind recordKind, length int) []byte {
	return binary.BigEndian.AppendUint16([]byte{byte(kind), legacyRecordMajor, legacyRecordMinor}, uint16(length))
}

func lastRecordBytes(stream []byte) int {
	var last int
	for len(stream) >= recordHeaderBytes {
		last = int(binary.BigEndian.Uint16(stream[recordHeaderBytes-recordLengthBytes:]))
		stream = stream[min(len(stream), recordHeaderBytes+last):]
	}
	return last
}

func messageHeader(kind byte, length int) []byte {
	return binary.BigEndian.AppendUint32(nil, uint32(kind)<<messageLengthBits|uint32(length))
}

func (c *recordConn) record(kind recordKind, payload []byte) []byte {
	header := recordHeader(dataRecord, len(payload)+recordOverheadBytes)
	nonce := bytes.Clone(c.nonce)
	tail := nonce[len(nonce)-sequenceBytes:]
	binary.BigEndian.PutUint64(tail, binary.BigEndian.Uint64(tail)^c.sequence)
	c.sequence++
	return c.sealer.Seal(header, nonce, append(bytes.Clone(payload), byte(kind)), header)
}

func (c *recordConn) use(secret []byte) {
	c.t.Helper()
	block, err := aes.NewCipher(expand(c.t, secret, keyLabel, trafficKeyBytes))
	if err != nil {
		c.t.Fatalf("traffic cipher: %v", err)
	}
	sealer, err := cipher.NewGCM(block)
	if err != nil {
		c.t.Fatalf("traffic sealer: %v", err)
	}
	c.secret = secret
	c.sealer = sealer
	c.nonce = expand(c.t, secret, nonceLabel, trafficNonceBytes)
	c.sequence = 0
}

func loggedSecret(t *testing.T, keyLog string) []byte {
	t.Helper()
	_, after, logged := strings.Cut(keyLog, clientTrafficSecret)
	fields := strings.Fields(after)
	if !logged || len(fields) < 2 {
		t.Fatalf("the handshake logged no %s", clientTrafficSecret)
	}
	secret, err := hex.DecodeString(fields[1])
	if err != nil {
		t.Fatalf("decode the traffic secret: %v", err)
	}
	return secret
}

func expand(t *testing.T, secret []byte, label string, length int) []byte {
	t.Helper()
	full := labelPrefix + label
	info := binary.BigEndian.AppendUint16(nil, uint16(length))
	info = append(info, byte(len(full)))
	info = append(info, full...)
	info = append(info, 0)
	key, err := hkdf.Expand(sha256.New, secret, string(info), length)
	if err != nil {
		t.Fatalf("expand %q: %v", label, err)
	}
	return key
}
