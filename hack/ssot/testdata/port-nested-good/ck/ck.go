package ck

import "example.com/n/proc"

type File struct {
	Written int
}

func (f *File) Write(p []byte) (int, error) {
	f.Written += len(p)
	return len(p), nil
}

func (f *File) Close() error {
	return nil
}

type Sink struct{}

func (Sink) Begin() (proc.Writer, error) {
	return &File{}, nil
}
