package natsjs

import (
	"context"
	"errors"
	"sync"
)

type CutReason string

const (
	CutWhileDialing CutReason = "a dial was under way"
	CutWhileWriting CutReason = "a write was stuck in the socket"
	CutUnanswered   CutReason = "nats did not end the connection in time"
)

var errWireCut = errors.New("the link was closed by force")

type wire struct {
	lock    sync.Mutex
	over    bool
	abandon context.CancelFunc
	conn    *cutConn
}

func (w *wire) dialing(abandon context.CancelFunc) error {
	w.lock.Lock()
	defer w.lock.Unlock()
	if w.over {
		return errWireCut
	}
	w.abandon = abandon
	return nil
}

func (w *wire) dialFailed() {
	w.lock.Lock()
	defer w.lock.Unlock()
	w.abandon = nil
}

func (w *wire) dialed(conn *cutConn) error {
	w.lock.Lock()
	defer w.lock.Unlock()
	w.abandon = nil
	w.conn = conn
	if w.over {
		return errors.Join(errWireCut, w.closeSocket())
	}
	return nil
}

func (w *wire) cut() (CutReason, error) {
	w.lock.Lock()
	defer w.lock.Unlock()
	w.over = true
	if w.abandon != nil {
		w.abandon()
		return CutWhileDialing, nil
	}
	reason := CutUnanswered
	if w.conn != nil && w.conn.writing.Load() > 0 {
		reason = CutWhileWriting
	}
	return reason, w.closeSocket()
}

func (w *wire) closeSocket() error {
	if w.conn == nil {
		return nil
	}
	return w.conn.closeOnce()
}
