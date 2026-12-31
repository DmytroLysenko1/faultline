package graphservice

import (
	"net/http"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
)

const (
	headerContentEncoding = "Content-Encoding"
	headerGRPCEncoding    = "Grpc-Encoding"
	encodingIdentity      = "identity"
)

type shrinkingWriter struct {
	http.ResponseWriter
	held *reservation
}

func (w *shrinkingWriter) Write(body []byte) (int, error) {
	w.held.shrink(compressed(w.Header()))
	written, err := w.ResponseWriter.Write(body)
	w.held.checkDeadline(w.held.request.Context(), limit.StageAnswer, err)
	return written, err
}

func (w *shrinkingWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *shrinkingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func compressed(header http.Header) bool {
	for _, name := range []string{headerContentEncoding, headerGRPCEncoding} {
		if encoding := header.Get(name); encoding != "" && encoding != encodingIdentity {
			return true
		}
	}
	return false
}
