package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

var (
	ErrNotFound = errors.New("not found")
	ErrStorage  = errors.New("storage")
	errNoRows   = errors.New("no rows")
)

type Store struct {
	logger *slog.Logger
}

func (s *Store) Find(ctx context.Context, key string) (string, error) {
	value, err := s.get(ctx, key)
	if errors.Is(err, errNoRows) {
		return "", fmt.Errorf("find %s: %w", key, ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("find %s: %w", key, errors.Join(ErrStorage, err))
	}
	return value, nil
}

func (s *Store) Serve(ctx context.Context, keys []string) {
	for _, key := range keys {
		if _, err := s.Find(ctx, key); err != nil {
			s.logger.ErrorContext(ctx, "find failed", "key", key, "error", err)
		}
	}
}

func Classify(ctx context.Context, s *Store, key string) bool {
	_, err := s.Find(ctx, key)
	return errors.Is(err, ErrNotFound)
}

func (s *Store) get(_ context.Context, key string) (string, error) {
	if key == "" {
		return "", errNoRows
	}
	return key, nil
}
