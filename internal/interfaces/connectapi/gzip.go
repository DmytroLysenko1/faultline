package connectapi

import (
	stdgzip "compress/gzip"
	"io"

	"connectrpc.com/connect"
	"github.com/klauspost/compress/gzip"
)

const (
	gzipEncoding = "gzip"
	answerLevel  = 6
)

func zippedAnswers() connect.HandlerOption {
	return connect.WithCompression(gzipEncoding, requestUnzipper, answerZipper)
}

func requestUnzipper() connect.Decompressor {
	return new(stdgzip.Reader)
}

func answerZipper() connect.Compressor {
	zipper, err := gzip.NewWriterLevel(io.Discard, answerLevel)
	if err != nil {
		panic(err)
	}
	return zipper
}
