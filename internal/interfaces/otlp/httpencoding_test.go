package otlp

import (
	"net/http"
	"testing"

	"github.com/google/go-cmp/cmp"
)

type negotiation struct {
	Status   int
	Encoding contentEncoding
}

type requestHeaders struct {
	contentType []string
	encoding    []string
	length      int64
}

func negotiationOf(t *testing.T, args requestHeaders) negotiation {
	t.Helper()
	header := http.Header{}
	for _, value := range args.contentType {
		header.Add("Content-Type", value)
	}
	for _, value := range args.encoding {
		header.Add("Content-Encoding", value)
	}
	negotiated, err := negotiate(header, args.length)
	if err == nil {
		return negotiation{
			Status:   statusAccepted,
			Encoding: negotiated.Encoding,
		}
	}
	failure, matched := httpFailureOf(err)
	if !matched {
		t.Fatalf("negotiate error %v has no HTTP rule", err)
	}
	return negotiation{
		Status: failure.code,
	}
}

func refused415() negotiation {
	return negotiation{
		Status: http.StatusUnsupportedMediaType,
	}
}

func TestHTTPRefusesEverythingButProtobufWith415(t *testing.T) {
	tests := []struct {
		name string
		args requestHeaders
		want negotiation
	}{
		{
			name: "application/json",
			args: requestHeaders{
				contentType: []string{"application/json"},
			},
			want: refused415(),
		},
		{
			name: "application/json with charset",
			args: requestHeaders{
				contentType: []string{"application/json; charset=utf-8"},
			},
			want: refused415(),
		},
		{
			name: textMediaType,
			args: requestHeaders{
				contentType: []string{textMediaType},
			},
			want: refused415(),
		},
		{
			name: "no content type",
			want: refused415(),
		},
		{
			name: "two content types",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String(), protobufMediaType.String()},
			},
			want: refused415(),
		},
		{
			name: "unparsable content type",
			args: requestHeaders{
				contentType: []string{"application/"},
			},
			want: refused415(),
		},
		{
			name: "protobuf type with a suffix",
			args: requestHeaders{
				contentType: []string{"application/x-protobufz"},
			},
			want: refused415(),
		},
		{
			name: "br encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"br"},
			},
			want: refused415(),
		},
		{
			name: "deflate encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"deflate"},
			},
			want: refused415(),
		},
		{
			name: "gzip, gzip in one value",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"gzip, gzip"},
			},
			want: refused415(),
		},
		{
			name: "gzip in two values",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"gzip", "gzip"},
			},
			want: refused415(),
		},
		{
			name: "x-gzip encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"x-gzip"},
			},
			want: refused415(),
		},
		{
			name: "gzip with a dotted capital I",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"gzİp"},
			},
			want: refused415(),
		},
		{
			name: "mixed case protobuf type",
			args: requestHeaders{
				contentType: []string{"Application/X-Protobuf"},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
		{
			name: "protobuf type with charset",
			args: requestHeaders{
				contentType: []string{"application/x-protobuf; charset=utf-8"},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
		{
			name: "empty encoding is identity",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{""},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
		{
			name: "identity encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"identity"},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
		{
			name: "gzip encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"gzip"},
				length:      MaxRecvMsgBytes,
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: gzipEncoding,
			},
		},
		{
			name: "upper case gzip encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"GZIP"},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: gzipEncoding,
			},
		},
		{
			name: "capitalised identity encoding",
			args: requestHeaders{
				contentType: []string{protobufMediaType.String()},
				encoding:    []string{"Identity"},
			},
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := negotiationOf(t, tt.args)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("negotiation mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPContentLengthOverLimitIs413(t *testing.T) {
	tests := []struct {
		name string
		args int64
		want negotiation
	}{
		{
			name: "one byte over 4 MiB",
			args: MaxRecvMsgBytes + 1,
			want: negotiation{
				Status: http.StatusRequestEntityTooLarge,
			},
		},
		{
			name: "exactly 4 MiB",
			args: MaxRecvMsgBytes,
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
		{
			name: "chunked has no length yet",
			args: -1,
			want: negotiation{
				Status:   http.StatusOK,
				Encoding: identityEncoding,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := negotiationOf(t, requestHeaders{
				contentType: []string{protobufMediaType.String()},
				length:      tt.args,
			})
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("negotiation mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
