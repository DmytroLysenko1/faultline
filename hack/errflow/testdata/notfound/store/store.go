package store

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound = errors.New("not found")
	errNoRows   = errors.New("no rows")
	ErrDenied   = errors.New("denied")
)

type MissingError struct {
	Key string
}

func (e *MissingError) Error() string {
	return "missing " + e.Key
}

type KeyNotFoundError struct {
	Key string
}

func (e *KeyNotFoundError) Error() string {
	return "key not found " + e.Key
}

type Record struct {
	Value string
}

type driver struct{}

func (driver) Get(key string) (Record, error) {
	if key == "" {
		return Record{}, errNoRows
	}
	return Record{Value: key}, nil
}

type Repository struct {
	db driver
}

func (r Repository) EveryErrorIsMissing(key string) (Record, error) {
	found, err := r.db.Get(key)
	if err != nil {
		return Record{}, ErrNotFound
	}
	return found, nil
}

func (r Repository) EveryErrorIsMissingWrapped(key string) (Record, error) {
	found, err := r.db.Get(key)
	if err != nil {
		return Record{}, fmt.Errorf("get %s: %w", key, errors.Join(ErrNotFound, err))
	}
	return found, nil
}

func (r Repository) EveryErrorIsAMissingType(key string) (Record, error) {
	if _, err := r.db.Get(key); err != nil {
		return Record{}, &KeyNotFoundError{Key: key}
	}
	return Record{}, nil
}

func (r Repository) Discriminated(key string) (Record, error) {
	found, err := r.db.Get(key)
	if errors.Is(err, errNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("get %s: %w", key, err)
	}
	return found, nil
}

func (r Repository) DiscriminatedInside(key string) (Record, error) {
	found, err := r.db.Get(key)
	if err != nil {
		if errors.Is(err, errNoRows) {
			return Record{}, ErrNotFound
		}
		return Record{}, fmt.Errorf("get %s: %w", key, err)
	}
	return found, nil
}

func (r Repository) DiscriminatedBySwitch(key string) (Record, error) {
	found, err := r.db.Get(key)
	if err != nil {
		switch {
		case errors.Is(err, errNoRows):
			return Record{}, ErrNotFound
		default:
			return Record{}, fmt.Errorf("get %s: %w", key, err)
		}
	}
	return found, nil
}

func (r Repository) OtherSentinel(key string) (Record, error) {
	found, err := r.db.Get(key)
	if err != nil {
		return Record{}, ErrDenied
	}
	return found, nil
}

func (r Repository) NotFromACall(key string, err error) (Record, error) {
	if err != nil {
		return Record{}, ErrNotFound
	}
	return Record{Value: key}, nil
}

func (r Repository) MissingIsNotNotFound(key string) (Record, error) {
	if _, err := r.db.Get(key); err != nil {
		return Record{}, &MissingError{Key: key}
	}
	return Record{}, nil
}
