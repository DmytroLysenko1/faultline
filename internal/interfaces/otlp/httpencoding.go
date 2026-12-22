package otlp

import (
	"errors"
	"fmt"
	"mime"
	"net/http"
	"strings"
)

type mediaType string

const protobufMediaType mediaType = "application/x-protobuf"

func (m mediaType) String() string {
	return string(m)
}

type contentEncoding string

func (e contentEncoding) names(value string) bool {
	return strings.EqualFold(value, string(e))
}

const (
	identityEncoding contentEncoding = "identity"
	gzipEncoding     contentEncoding = "gzip"
	absentEncoding   contentEncoding = ""
	servedEncodings                  = string(identityEncoding) + " and " + string(gzipEncoding)
)

var (
	errUnsupportedMediaType = errors.New("request content type is not " + string(protobufMediaType))
	errUnsupportedEncoding  = errors.New("request content encoding is not one of " + servedEncodings)
	errBodyTooLarge         = errors.New("request body exceeds the size limit")
)

type negotiatedBody struct {
	Encoding contentEncoding
}

func negotiate(header http.Header, contentLength int64) (negotiatedBody, error) {
	if err := mediaOf(header); err != nil {
		return negotiatedBody{}, err
	}
	encoding, err := encodingOf(header)
	if err != nil {
		return negotiatedBody{}, err
	}
	if err := sizeOf(contentLength); err != nil {
		return negotiatedBody{}, err
	}
	return negotiatedBody{
		Encoding: encoding,
	}, nil
}

func mediaOf(header http.Header) error {
	values := header.Values(contentTypeHeader.String())
	if len(values) != 1 {
		return fmt.Errorf("%d content types: %w", len(values), errUnsupportedMediaType)
	}
	media, _, err := mime.ParseMediaType(values[0])
	if err != nil {
		return fmt.Errorf("%w: %w", errUnsupportedMediaType, err)
	}
	if mediaType(media) != protobufMediaType {
		return fmt.Errorf("%q: %w", media, errUnsupportedMediaType)
	}
	return nil
}

func encodingOf(header http.Header) (contentEncoding, error) {
	values := header.Values(contentEncodingHeader.String())
	if len(values) == 0 {
		return identityEncoding, nil
	}
	if len(values) > 1 {
		return absentEncoding, fmt.Errorf("%d content encodings: %w", len(values), errUnsupportedEncoding)
	}
	switch encoding := values[0]; {
	case absentEncoding.names(encoding), identityEncoding.names(encoding):
		return identityEncoding, nil
	case gzipEncoding.names(encoding):
		return gzipEncoding, nil
	default:
		return absentEncoding, fmt.Errorf("%q: %w", encoding, errUnsupportedEncoding)
	}
}

func sizeOf(contentLength int64) error {
	if contentLength > MaxRecvMsgBytes {
		return fmt.Errorf("content length %d: %w", contentLength, errBodyTooLarge)
	}
	return nil
}
