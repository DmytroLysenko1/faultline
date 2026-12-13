package main

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"time"
)

type registry struct{}

func (r *registry) pick(name string) int {
	switch name {
	case "a", "b":
		return 1
	default:
		return 0
	}
}

type holder[T any] struct {
	items map[string]T
}

func (h holder[T]) lookup(key string) T {
	return h.items[key]
}

func waits(done, quit chan int) {
	select {
	case <-done:
	case <-quit:
	}
}

func spawns(group *sync.WaitGroup) {
	group.Go(func() {})
	go func() {}()
	time.AfterFunc(time.Second, func() {})
}

func loops(items []int) int {
	total := 0
	for _, item := range items {
		total += item
	}
	for total < 10 {
		total++
	}
	return total
}

func bounds(first, second int) int {
	return min(first, max(second, 1))
}

func fallback(value string) string {
	return cmp.Or(value, "x")
}

func classify(err error) bool {
	if errors.Is(err, context.Canceled) {
		return true
	}
	return false
}

func both(first, second bool) bool {
	joined := first && second
	return joined
}

func negated(flag bool) bool {
	return !flag
}

func guarded(first, second bool) int {
	if first && second {
		return 1
	}
	return 0
}

var handler = func(value int) bool {
	return value > 1
}

func commaOk(values map[string]int) int {
	value, ok := values["a"]
	if !ok {
		return 0
	}
	return value
}

func swallowed(err error) error {
	if err != nil {
		return nil
	}
	return err
}

func main() {}
