package resilience

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// TransientStatus identifies HTTP responses suitable for retrying a read.
func TransientStatus(status int) bool {
	switch status {
	case 408, 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

func NetworkError(err error) bool {
	var network net.Error
	return errors.As(err, &network)
}

type RetryConfig struct {
	Attempts                        int
	InitialDelay, MaxDelay, Timeout time.Duration
	Multiplier                      int
}

func Retry[T any](ctx context.Context, cfg RetryConfig, temporary func(error) bool, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	logger := slog.With("trace_id", trace.SpanContextFromContext(ctx).TraceID().String())
	var zero T
	delay := min(cfg.InitialDelay, cfg.MaxDelay)
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			logger.Warn("retry stopped", "attempts", attempt-1, "error", err)
			return zero, err
		}
		value, err := call(ctx)
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		switch {
		case err == nil:
			logger.Info("retry finished", "attempt", attempt, "outcome", "success")
			return value, nil
		case ctx.Err() != nil || attempt >= cfg.Attempts || !temporary(err):
			logger.Warn("retry finished", "attempt", attempt, "outcome", "error", "error", err)
			return zero, err
		}
		logger.Warn("retry scheduled", "attempt", attempt, "error", err, "delay", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			logger.Warn("retry stopped", "attempts", attempt, "error", ctx.Err())
			return zero, ctx.Err()
		case <-timer.C:
		}
		if delay > cfg.MaxDelay/time.Duration(cfg.Multiplier) {
			delay = cfg.MaxDelay
		} else {
			delay *= time.Duration(cfg.Multiplier)
		}
	}
}
