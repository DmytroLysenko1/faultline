package store

import (
	"errors"
	"fmt"
)

var (
	ErrMissing = errors.New("missing")
	ErrClosed  = errors.New("closed")
)

type ConflictError struct {
	Key string
}

func (e *ConflictError) Error() string {
	return "conflict " + e.Key
}

type Store struct{}

func (Store) lookup(key string) error {
	if key == "" {
		return ErrMissing
	}
	if key == "closed" {
		return ErrClosed
	}
	return &ConflictError{Key: key}
}

func (s Store) PrintsWithV(key string) error {
	if err := s.lookup(key); err != nil {
		return fmt.Errorf("lookup %s: %v", key, err)
	}
	return nil
}

func (s Store) CopiesText(key string) error {
	err := s.lookup(key)
	if err != nil {
		return errors.New("lookup failed: " + err.Error())
	}
	return nil
}

func (s Store) LosesTheType(key string) error {
	err := s.lookup(key)
	if err != nil {
		return fmt.Errorf("lookup %s: %s", key, err.Error())
	}
	return nil
}

func (s Store) Wraps(key string) error {
	if err := s.lookup(key); err != nil {
		return fmt.Errorf("lookup %s: %w", key, err)
	}
	return nil
}

func (s Store) KeepsOneWithW(key string) error {
	if err := s.lookup(key); err != nil {
		return fmt.Errorf("lookup %s: %w (%v)", key, err, err)
	}
	return nil
}

func (s Store) Unchecked(key string) error {
	if err := s.lookup(key); err != nil {
		return fmt.Errorf("lookup %s: %v", key, err)
	}
	return nil
}

func (Store) find(key string) error {
	if key == "" {
		return ErrMissing
	}
	return nil
}

func (s Store) LosesWhatNobodyChecks(key string) error {
	if err := s.find(key); err != nil {
		return fmt.Errorf("close %s: %v", key, err)
	}
	return nil
}

func (s Store) PrintsBehindAPort(key string) error {
	if err := s.lookup(key); err != nil {
		return fmt.Errorf("port %s: %v", key, err)
	}
	return nil
}
