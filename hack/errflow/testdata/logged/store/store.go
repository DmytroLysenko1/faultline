package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

var ErrStorage = errors.New("storage")

type Store struct {
	logger *slog.Logger
}

func (s *Store) LogsAndReturns(ctx context.Context, id string) error {
	if err := s.write(ctx, id); err != nil {
		s.logger.ErrorContext(ctx, "write failed", "id", id, "error", err)
		return fmt.Errorf("write %s: %w", id, err)
	}
	return nil
}

func (s *Store) LogsWrappedAndReturnsIt(ctx context.Context, id string) error {
	err := s.write(ctx, id)
	if err != nil {
		wrapped := fmt.Errorf("write %s: %w", id, errors.Join(ErrStorage, err))
		slog.Warn("write failed", "error", wrapped)
		return wrapped
	}
	return nil
}

func (s *Store) LogsAndReturnsBuiltLater(ctx context.Context, id string) error {
	err := s.write(ctx, id)
	if err != nil {
		s.logger.Warn("write failed", "error", err)
		wrapped := fmt.Errorf("write %s: %w", id, err)
		return wrapped
	}
	return nil
}

func (s *Store) ReturnsOnly(ctx context.Context, id string) error {
	if err := s.write(ctx, id); err != nil {
		return fmt.Errorf("write %s: %w", id, err)
	}
	return nil
}

func (s *Store) LogsAndRecovers(ctx context.Context, id string) error {
	if err := s.write(ctx, id); err != nil {
		s.logger.ErrorContext(ctx, "write failed, next tick retries", "error", err)
		return nil
	}
	return nil
}

func (s *Store) LogsAtInfoAndReturns(ctx context.Context, id string) error {
	if err := s.write(ctx, id); err != nil {
		s.logger.InfoContext(ctx, "write failed", "error", err)
		return err
	}
	return nil
}

func (s *Store) FinalHandler(ctx context.Context, ids []string) {
	for _, id := range ids {
		if err := s.write(ctx, id); err != nil {
			s.logger.ErrorContext(ctx, "write failed", "id", id, "error", err)
		}
	}
}

func (s *Store) write(_ context.Context, id string) error {
	if id == "" {
		return ErrStorage
	}
	return nil
}
