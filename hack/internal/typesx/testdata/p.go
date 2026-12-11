package p

import (
	"errors"
	"os"
	"sync"
)

type T struct{}

func (T) ByValue() {}

func (*T) ByPointer() {}

func Generic[E any](element E) {}

var (
	failure  = errors.New("x")
	flag     = failure != nil
	constant = true
	number   = 1
	paren    = (failure)
	names    = []int{1, 2}
	pairs    = map[string]int{"k": 1}
)

func use() {
	os.Exit(1)
	var group sync.WaitGroup
	group.Go(func() {})
	var value T
	value.ByValue()
	(&value).ByPointer()
	Generic(1)
	_ = len(names)
	_ = number
}
