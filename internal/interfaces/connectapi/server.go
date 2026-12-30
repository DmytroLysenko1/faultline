package connectapi

import (
	"io"
	"log/slog"
	"net/http"
	"time"
)

const (
	ReadHeaderTimeout = 5 * time.Second
	ReadTimeout       = 30 * time.Second
	IdleTimeout       = 120 * time.Second

	HealthPath = "/healthz"
	ReadyPath  = "/readyz"

	readyBody    = "ok\n"
	notReadyBody = "not ready\n"
)

type readiness interface {
	Ready() bool
}

func NewServer(handler http.Handler, options *Options) *http.Server {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: ReadHeaderTimeout,
		ReadTimeout:       ReadTimeout,
		WriteTimeout:      options.Timeout + options.SendTimeout,
		IdleTimeout:       IdleTimeout,
		Protocols:         protocols,
		ErrorLog:          slog.NewLogLogger(options.Logger.Handler(), slog.LevelWarn),
		HTTP2: &http.HTTP2Config{
			WriteByteTimeout: options.SendTimeout,
		},
	}
}

func Health(ready readiness) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		status, body := http.StatusOK, readyBody
		if !ready.Ready() {
			status, body = http.StatusServiceUnavailable, notReadyBody
		}
		writer.WriteHeader(status)
		if _, err := io.WriteString(writer, body); err != nil {
			return
		}
	})
}
