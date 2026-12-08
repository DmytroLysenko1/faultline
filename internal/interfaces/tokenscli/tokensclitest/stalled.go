package tokensclitest

import (
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	CommandExitLimit = 10 * time.Second

	pipeChunk = 64 << 10
	pipeEnds  = 2
)

type EnteredWriter struct {
	Writer  io.Writer
	Entered chan struct{}
}

func (w *EnteredWriter) Write(p []byte) (int, error) {
	select {
	case <-w.Entered:
	default:
		close(w.Entered)
	}
	return w.Writer.Write(p)
}

type StalledStdout struct {
	Writer      int
	Stdout      *os.File
	CloseReader func() error
}

func PipeDescriptors() ([]int, error) {
	descriptors := make([]int, pipeEnds)
	return descriptors, syscall.Pipe(descriptors)
}

func SocketDescriptors() ([]int, error) {
	descriptors, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	return descriptors[:], err
}

func StalledOutput(t *testing.T, open func() ([]int, error)) *StalledStdout {
	t.Helper()
	descriptors, err := open()
	if err != nil {
		t.Fatalf("open the descriptors: %v", err)
	}
	reader := DescriptorFile(t, descriptors[0], "reader")
	output := &StalledStdout{
		Writer:      descriptors[1],
		Stdout:      DescriptorFile(t, descriptors[1], "stdout"),
		CloseReader: sync.OnceValue(reader.Close),
	}
	t.Cleanup(func() {
		if err := errors.Join(output.CloseReader(), output.Stdout.Close()); err != nil {
			t.Errorf("close the descriptors: %v", err)
		}
	})
	fillDescriptor(t, descriptors[1])
	return output
}

func DescriptorFile(t *testing.T, descriptor int, name string) *os.File {
	t.Helper()
	file := os.NewFile(uintptr(descriptor), name)
	if file == nil {
		t.Fatalf("descriptor %d is not a valid file for %s", descriptor, name)
	}
	return file
}

func fillDescriptor(t *testing.T, descriptor int) {
	t.Helper()
	if err := syscall.SetNonblock(descriptor, true); err != nil {
		t.Fatalf("SetNonblock: %v", err)
	}
	if err := writeUntilFull(descriptor); err != nil {
		t.Fatalf("fill the descriptor: %v", err)
	}
	if err := syscall.SetNonblock(descriptor, false); err != nil {
		t.Fatalf("SetNonblock: %v", err)
	}
}

func Nonblocking(t *testing.T, descriptor int) bool {
	t.Helper()
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(descriptor), syscall.F_GETFL, 0)
	if errno != 0 {
		t.Fatalf("F_GETFL: %v", errno)
	}
	return flags&syscall.O_NONBLOCK != 0
}

func writeUntilFull(descriptor int) error {
	chunk := make([]byte, pipeChunk)
	for {
		_, err := syscall.Write(descriptor, chunk)
		if errors.Is(err, syscall.EAGAIN) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
