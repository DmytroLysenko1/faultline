package otlp

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"

	"google.golang.org/grpc/peer"
)

func connContext(ctx context.Context, conn net.Conn) context.Context {
	return peer.NewContext(ctx, &peer.Peer{
		Addr: conn.RemoteAddr(),
	})
}

func newHTTPServer(ctx context.Context, handler *httpHandler, certificate *tls.Certificate, options Options) *http.Server {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	return &http.Server{
		Handler:                      handler,
		TLSConfig:                    httpTransportSecurity(certificate),
		Protocols:                    protocols,
		ReadHeaderTimeout:            ConnectionTimeout,
		ReadTimeout:                  options.SlotHoldLimit + ConnectionTimeout,
		IdleTimeout:                  MaxConnectionIdle,
		MaxHeaderBytes:               MaxHeaderListBytes,
		DisableGeneralOptionsHandler: true,
		ConnContext:                  connContext,
		ErrorLog:                     log.New(handler.export.events, "", 0),
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func httpTransportSecurity(certificate *tls.Certificate) *tls.Config {
	if certificate == nil {
		return nil
	}
	return httpTLS(certificate)
}

func serveHTTP(server *http.Server, listener net.Listener) error {
	if server.TLSConfig != nil {
		return fmt.Errorf("serve otlp http over tls: %w", server.ServeTLS(listener, "", ""))
	}
	return fmt.Errorf("serve otlp http: %w", server.Serve(listener))
}
