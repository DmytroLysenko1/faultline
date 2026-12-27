package filetest

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

const (
	FileMode       fs.FileMode = 0o600
	readOnlyMode   fs.FileMode = 0o500
	ownerAllMode   fs.FileMode = 0o700
	unreadableMode fs.FileMode = 0o000
	tempPattern                = "file-*"
	linkName                   = "link"
	loopName                   = "loop"
	longNameFill               = "n"
	nameMax                    = 255
	rootUID                    = 0

	OpenOp = "open"
	ReadOp = "read"
)

func Write(tb testing.TB, name string, contents []byte) string {
	tb.Helper()
	return WriteAt(tb, filepath.Join(tb.TempDir(), name), contents)
}

func WriteAt(tb testing.TB, path string, contents []byte) string {
	tb.Helper()
	if err := os.WriteFile(path, contents, FileMode); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
	return path
}

func Copy(tb testing.TB, from string) string {
	tb.Helper()
	return CopyAt(tb, from, tb.TempDir())
}

func CopyAt(tb testing.TB, from, to string) string {
	tb.Helper()
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		tb.Fatalf("copy %s: %v", from, err)
	}
	return to
}

func Open(tb testing.TB) *os.File {
	tb.Helper()
	file, err := os.CreateTemp(tb.TempDir(), tempPattern)
	if err != nil {
		tb.Fatalf("create a temporary file: %v", err)
	}
	tb.Cleanup(func() {
		if err := file.Close(); err != nil {
			tb.Errorf("close %s: %v", file.Name(), err)
		}
	})
	return file
}

func Link(tb testing.TB, target string) string {
	tb.Helper()
	link := filepath.Join(tb.TempDir(), linkName)
	LinkAt(tb, link, target)
	return link
}

func LinkAt(tb testing.TB, link, target string) {
	tb.Helper()
	if err := os.Symlink(target, link); err != nil {
		tb.Fatalf("link %s to %s: %v", link, target, err)
	}
}

func Executable(tb testing.TB, name string, contents []byte) string {
	tb.Helper()
	return ExecutableAt(tb, filepath.Join(tb.TempDir(), name), contents)
}

func ExecutableAt(tb testing.TB, path string, contents []byte) string {
	tb.Helper()
	if err := os.WriteFile(path, contents, ownerAllMode); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
	return path
}

func Fifo(tb testing.TB, name string) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), name)
	if err := syscall.Mkfifo(path, uint32(FileMode)); err != nil {
		tb.Fatalf("mkfifo %s: %v", path, err)
	}
	return path
}

func Loop(tb testing.TB) string {
	tb.Helper()
	loop := filepath.Join(tb.TempDir(), loopName)
	LinkAt(tb, loop, loop)
	return loop
}

func TooLongName(tb testing.TB) string {
	tb.Helper()
	return filepath.Join(tb.TempDir(), strings.Repeat(longNameFill, nameMax+1))
}

func ReadOnlyDir(tb testing.TB) string {
	tb.Helper()
	skipAsRoot(tb)
	dir := tb.TempDir()
	if err := os.Chmod(dir, readOnlyMode); err != nil {
		tb.Fatalf("make %s read-only: %v", dir, err)
	}
	tb.Cleanup(func() {
		if err := os.Chmod(dir, ownerAllMode); err != nil {
			tb.Errorf("make %s writable again: %v", dir, err)
		}
	})
	return dir
}

func Unreadable(tb testing.TB, path string) {
	tb.Helper()
	skipAsRoot(tb)
	if err := os.Chmod(path, unreadableMode); err != nil {
		tb.Fatalf("make %s unreadable: %v", path, err)
	}
}

func SystemFailure(op, path string) error {
	return &fs.PathError{
		Op:   op,
		Path: path,
		Err:  syscall.EIO,
	}
}

func skipAsRoot(tb testing.TB) {
	tb.Helper()
	if os.Geteuid() == rootUID {
		tb.Skip("root reads and writes past file permissions")
	}
}
