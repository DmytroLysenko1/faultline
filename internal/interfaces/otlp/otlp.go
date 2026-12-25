package otlp

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

const (
	MaxRecvMsgBytes       = 4 << 20
	MaxHeaderListBytes    = 16 << 10
	MaxConcurrentStreams  = 10
	ExportHeapRatio       = 11
	MaxDecodedBytes       = 32 << 20
	MaxNestingDepth       = 32
	KeepaliveMinTime      = 10 * time.Second
	KeepaliveTime         = 30 * time.Second
	KeepaliveTimeout      = 10 * time.Second
	MaxConnectionIdle     = time.Minute
	MaxConnectionAge      = 5 * time.Minute
	MaxConnectionAgeGrace = 10 * time.Second
	ConnectionTimeout     = 3 * time.Second
	StopGrace             = ConnectionTimeout + handshakeSlack
	RetryDelay            = time.Second
	LogInterval           = 10 * time.Second
	MaxErrorMessageBytes  = 1 << 10
	MaxSpansPerRequest    = MaxDecodedBytes / decodelimit.MinSpanWeight

	handshakeSlack = 500 * time.Millisecond

	RequestSlots             = 10
	MinTokenShare            = 2
	ActiveTokenWindow        = 10 * time.Second
	SlotHoldLimit            = 15 * time.Second
	ClientRetryGapMax        = 45 * time.Second
	WaitingTokenWindow       = SlotHoldLimit + ClientRetryGapMax
	DefaultRequestsPerSecond = 2000
	MaxRequestsPerSecond     = 100_000
	StreamWindowBytes        = 64 << 10
	ConnWindowBytes          = MaxConcurrentStreams * MaxRecvMsgBytes

	DefaultMaxConnections         = 64
	DefaultAllMaxConnections      = 4
	MaxMaxConnections             = 1024
	ConnectionHeapBytes           = 80 << 10
	RefusalHeapBaseBytes          = 12 << 20
	RefusalHeapPerConnectionBytes = 2 << 20

	httpBufferBytes           = 4 << 10
	httpBuffers               = 2
	httpTLSRecordBytes        = 16_645
	httpConnectionStructBytes = 4 << 10
	httpPooledStructBytes     = 2 << 10
	httpPoolGenerations       = 2
	httpReceivedBytes         = receivedBudgetBytes + httpTLSRecordBytes
	httpConnectionBytes       = httpReceivedBytes + httpBuffers*httpBufferBytes + httpConnectionStructBytes
	httpPooledBytes           = readBudgetBytes + httpBuffers*httpBufferBytes + httpPooledStructBytes
	httpRetainedBytes         = httpConnectionBytes + httpPoolGenerations*httpPooledBytes
)

func MaxBatchFootprint() int64 {
	return batch.MaxFootprint(MaxDecodedBytes, MaxSpansPerRequest, decodelimit.MinSpanWeight)
}

type clock interface {
	Now() time.Time
}

type Keepalive struct {
	Time                  time.Duration
	Timeout               time.Duration
	MaxConnectionIdle     time.Duration
	MaxConnectionAge      time.Duration
	MaxConnectionAgeGrace time.Duration
}

type Options struct {
	Keepalive     Keepalive
	SlotHoldLimit time.Duration
	Clock         clock
	Logger        *slog.Logger
}

func (o Options) validate() error {
	if o.SlotHoldLimit <= 0 {
		return fmt.Errorf("slot hold limit %s: %w", o.SlotHoldLimit, errInvalidOptions)
	}
	if o.Clock == nil || o.Logger == nil {
		return fmt.Errorf("clock or logger missing: %w", errInvalidOptions)
	}
	return nil
}

func DefaultOptions(logger *slog.Logger, clock clock) Options {
	return Options{
		Keepalive: Keepalive{
			Time:                  KeepaliveTime,
			Timeout:               KeepaliveTimeout,
			MaxConnectionIdle:     MaxConnectionIdle,
			MaxConnectionAge:      MaxConnectionAge,
			MaxConnectionAgeGrace: MaxConnectionAgeGrace,
		},
		SlotHoldLimit: SlotHoldLimit,
		Clock:         clock,
		Logger:        logger,
	}
}

func AdmissionLimits(requestsPerSecond int) admission.Limits {
	return admission.Limits{
		Slots:             RequestSlots,
		MinShare:          MinTokenShare,
		ActiveWindow:      ActiveTokenWindow,
		WaitingWindow:     WaitingTokenWindow,
		RequestsPerSecond: requestsPerSecond,
	}
}

func WorstHeapBytes() int64 {
	return RequestSlots * MaxRecvMsgBytes * ExportHeapRatio
}

func ConnectionLimits(maxConnections int) connlimit.Limits {
	return connlimit.Limits{
		MaxConnections:     maxConnections,
		ActiveWindow:       ActiveTokenWindow,
		RefusalLogInterval: LogInterval,
	}
}

func ConnectionsHeapBytes(maxConnections int) int64 {
	return int64(maxConnections)*(ConnectionHeapBytes+RefusalHeapPerConnectionBytes) + RefusalHeapBaseBytes
}

func HTTPConnectionsHeapBytes(maxConnections int) int64 {
	retained := ConnectionLimits(maxConnections).RetainedConnections()
	return int64(maxConnections)*ConnectionHeapBytes + int64(retained)*httpRetainedBytes
}
