package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	exitOK          = 0
	exitFailed      = 1
	exitBadInput    = 2
	protocolGRPC    = "grpc"
	protocolHTTP    = "http"
	tokenEnv        = "INGEST_TOKEN"
	defaultRecorded = "test/demo/otel-demo/traces.otlp.json.gz"
	defaultWorkers  = 4
	defaultDuration = 30 * time.Second
)

var (
	errProtocol = errors.New("protocol must be grpc or http")
	errCounts   = errors.New("graphs, workers and duration must be positive, warmup shorter than duration, rate not negative")
	errNoToken  = errors.New(tokenEnv + " is required")
)

type options struct {
	Recorded string
	Protocol string
	Address  string
	Token    string
	Gzip     bool
	Graphs   int
	Workers  int
	Rate     float64
	Warmup   time.Duration
	Duration time.Duration
}

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	parsed, err := parseOptions(args, stderr)
	if err != nil {
		return report(stderr, err, exitBadInput)
	}
	result, err := generate(ctx, clock.System{}, &parsed)
	if err != nil {
		return report(stderr, err, exitFailed)
	}
	if err := json.NewEncoder(stdout).Encode(result); err != nil {
		return report(stderr, err, exitFailed)
	}
	return exitOK
}

func report(stderr io.Writer, err error, code int) int {
	if _, writeErr := fmt.Fprintf(stderr, "loadgen: %v\n", err); writeErr != nil {
		return exitFailed
	}
	return code
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	flags := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	flags.SetOutput(stderr)
	parsed := options{
		Token: os.Getenv(tokenEnv),
	}
	flags.StringVar(&parsed.Recorded, "recorded", defaultRecorded, "recorded OTLP JSON lines, gzip")
	flags.StringVar(&parsed.Protocol, "protocol", protocolGRPC, "grpc or http")
	flags.StringVar(&parsed.Address, "address", "127.0.0.1:4317", "host:port of the OTLP receiver")
	flags.BoolVar(&parsed.Gzip, "gzip", true, "compress the requests")
	flags.IntVar(&parsed.Graphs, "graphs", 1, "copies of the recorded graph, each in its own namespace")
	flags.IntVar(&parsed.Workers, "workers", defaultWorkers, "connections, one request at a time on each")
	flags.Float64Var(&parsed.Rate, "rate", 0, "requests per second, 0 sends as fast as the answers come")
	flags.DurationVar(&parsed.Warmup, "warmup", 0, "part of the duration left out of the rates")
	flags.DurationVar(&parsed.Duration, "duration", defaultDuration, "how long new requests start")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if err := parsed.validate(); err != nil {
		return options{}, err
	}
	return parsed, nil
}

func (o *options) validate() error {
	if o.Protocol != protocolGRPC && o.Protocol != protocolHTTP {
		return errProtocol
	}
	if min(o.Graphs, o.Workers) < 1 || o.Rate < 0 {
		return errCounts
	}
	return o.validateRun()
}

func (o *options) validateRun() error {
	if o.Warmup < 0 || o.Warmup >= o.Duration {
		return errCounts
	}
	if o.Token == "" {
		return errNoToken
	}
	return nil
}
