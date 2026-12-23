package httpstoptest

import (
	"context"
	"net"
	"sync"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

type Server struct {
	Events       *logtest.EventLog
	Name         string
	Crash        chan error
	HangShutdown bool
	Sentinel     error
	CloseErr     error
	stopped      chan struct{}
	stopOnce     sync.Once
}

func NewServer(events *logtest.EventLog, name string, sentinel error) *Server {
	return &Server{
		Events:   events,
		Name:     name,
		Crash:    make(chan error, 1),
		Sentinel: sentinel,
		stopped:  make(chan struct{}),
	}
}

func (s *Server) Serve(net.Listener) error {
	select {
	case err := <-s.Crash:
		return err
	case <-s.stopped:
		return s.Sentinel
	}
}

func (s *Server) Release() {
	s.stopOnce.Do(func() {
		close(s.stopped)
	})
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.Events.Add(s.Name + ".shutdown")
	if s.HangShutdown {
		<-ctx.Done()
		return ctx.Err()
	}
	s.Release()
	return nil
}

func (s *Server) Close() error {
	s.Events.Add(s.Name + ".close")
	s.Release()
	return s.CloseErr
}
