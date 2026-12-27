package otlptest

import "testing"

const returnedBufferFiller = 0xaa

type StrictBuffers struct {
	tb   testing.TB
	lent map[*[]byte]struct{}
}

func NewStrictBuffers(tb testing.TB) *StrictBuffers {
	tb.Helper()
	return &StrictBuffers{
		tb:   tb,
		lent: map[*[]byte]struct{}{},
	}
}

func (s *StrictBuffers) Get(length int) *[]byte {
	buffer := new(make([]byte, length))
	s.lent[buffer] = struct{}{}
	return buffer
}

func (s *StrictBuffers) Put(buffer *[]byte) {
	if _, lent := s.lent[buffer]; !lent {
		s.tb.Error("a buffer came back that is not lent")
	}
	delete(s.lent, buffer)
	overwritten := (*buffer)[:cap(*buffer)]
	for index := range overwritten {
		overwritten[index] = returnedBufferFiller
	}
}

func (s *StrictBuffers) Lent() int {
	return len(s.lent)
}

func (s *StrictBuffers) AssertAllReturned() {
	s.tb.Helper()
	if len(s.lent) != 0 {
		s.tb.Errorf("%d buffers never came back", len(s.lent))
	}
}
