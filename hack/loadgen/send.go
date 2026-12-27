package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	exportMethod  = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	tracesPath    = "/v1/traces"
	gzipName      = "gzip"
	codecName     = "proto"
	authorization = "authorization"
	bearerScheme  = "Bearer "
	answerWithin  = 5 * time.Second
	maxAnswer     = 1 << 20
)

var errMessage = errors.New("unexpected message type")

type outcome struct {
	code     string
	accepted bool
	final    bool
	after    time.Duration
	rejected int64
}

type sender interface {
	send(ctx context.Context, body []byte) outcome
	close() error
}

func newSender(o *options) (sender, error) {
	if o.Protocol == protocolHTTP {
		return newHTTPSender(o)
	}
	return newGRPCSender(o)
}

type rawCodec struct{}

func (rawCodec) Name() string {
	return codecName
}

func (rawCodec) Marshal(message any) (mem.BufferSlice, error) {
	body, ok := message.([]byte)
	if !ok {
		return nil, errMessage
	}
	return mem.BufferSlice{mem.Copy(body, mem.DefaultBufferPool())}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, message any) error {
	answer, ok := message.(*[]byte)
	if !ok {
		return errMessage
	}
	*answer = data.Materialize()
	return nil
}

type grpcSender struct {
	conn     *grpc.ClientConn
	token    string
	settings []grpc.CallOption
}

func newGRPCSender(o *options) (*grpcSender, error) {
	settings := []grpc.CallOption{grpc.ForceCodecV2(rawCodec{})}
	if o.Gzip {
		if err := grpcgzip.SetLevel(gzip.BestSpeed); err != nil {
			return nil, err
		}
		settings = append(settings, grpc.UseCompressor(grpcgzip.Name))
	}
	conn, err := grpc.NewClient("passthrough:///"+o.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("grpc client: %w", err)
	}
	return &grpcSender{
		conn:     conn,
		token:    bearerScheme + o.Token,
		settings: settings,
	}, nil
}

func (s *grpcSender) close() error {
	return s.conn.Close()
}

func (s *grpcSender) send(ctx context.Context, body []byte) outcome {
	ctx = metadata.AppendToOutgoingContext(ctx, authorization, s.token)
	var answer []byte
	err := s.conn.Invoke(ctx, exportMethod, body, &answer, s.settings...)
	if err == nil {
		return acceptedWith(answer)
	}
	refused := status.Convert(err)
	return outcome{
		code:  refused.Code().String(),
		final: !retryable(refused),
		after: retryDelay(refused),
	}
}

func acceptedWith(answer []byte) outcome {
	response := ptraceotlp.NewExportResponse()
	if err := response.UnmarshalProto(answer); err != nil {
		return outcome{
			code:  "undecodable answer",
			final: true,
		}
	}
	return outcome{
		accepted: true,
		rejected: response.PartialSuccess().RejectedSpans(),
	}
}

func retryable(refused *status.Status) bool {
	switch refused.Code() {
	case codes.Canceled, codes.DeadlineExceeded, codes.Aborted, codes.OutOfRange, codes.Unavailable, codes.DataLoss:
		return true
	case codes.ResourceExhausted:
		return retryDelay(refused) > 0
	default:
		return false
	}
}

func retryDelay(refused *status.Status) time.Duration {
	for _, detail := range refused.Details() {
		if info, found := detail.(*errdetails.RetryInfo); found {
			return info.GetRetryDelay().AsDuration()
		}
	}
	return 0
}

type httpSender struct {
	client *http.Client
	target string
	token  string
	zipper *gzip.Writer
	zipped bytes.Buffer
}

func newHTTPSender(o *options) (*httpSender, error) {
	built := &httpSender{
		client: &http.Client{
			Transport: &http.Transport{
				DisableCompression: true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		target: "http://" + o.Address + tracesPath,
		token:  bearerScheme + o.Token,
	}
	if !o.Gzip {
		return built, nil
	}
	zipper, err := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	built.zipper = zipper
	return built, err
}

func (s *httpSender) close() error {
	s.client.CloseIdleConnections()
	return nil
}

func (s *httpSender) send(ctx context.Context, body []byte) outcome {
	sent, err := s.encoded(body)
	if err != nil {
		return outcome{
			code:  err.Error(),
			final: true,
		}
	}
	answer, err := s.post(ctx, sent)
	if err != nil {
		return outcome{
			code: "no answer",
		}
	}
	if answer.status == http.StatusOK {
		return acceptedWith(answer.payload)
	}
	seconds, err := strconv.Atoi(answer.retryAfter)
	if err != nil {
		seconds = 0
	}
	return outcome{
		code:  strconv.Itoa(answer.status),
		final: !retryableStatus(answer.status),
		after: time.Duration(seconds) * time.Second,
	}
}

func (s *httpSender) encoded(body []byte) ([]byte, error) {
	if s.zipper == nil {
		return bytes.Clone(body), nil
	}
	s.zipped.Reset()
	s.zipper.Reset(&s.zipped)
	if _, err := s.zipper.Write(body); err != nil {
		return nil, err
	}
	if err := s.zipper.Close(); err != nil {
		return nil, err
	}
	return bytes.Clone(s.zipped.Bytes()), nil
}

type httpAnswer struct {
	status     int
	retryAfter string
	payload    []byte
}

func (s *httpSender) post(ctx context.Context, body []byte) (httpAnswer, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.target, bytes.NewReader(body))
	if err != nil {
		return httpAnswer{}, err
	}
	request.Header.Set("Authorization", s.token)
	request.Header.Set("Content-Type", "application/x-protobuf")
	if s.zipper != nil {
		request.Header.Set("Content-Encoding", gzipName)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return httpAnswer{}, err
	}
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, maxAnswer))
	return httpAnswer{
		status:     response.StatusCode,
		retryAfter: response.Header.Get("Retry-After"),
		payload:    payload,
	}, errors.Join(readErr, response.Body.Close())
}

func retryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}
