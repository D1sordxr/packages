package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultDialTimeout = 30 * time.Second

// Dial connects to the broker, retrying while it is unavailable
// (ConnectAttempts times with ConnectBackoff between attempts).
func Dial(ctx context.Context, cfg *Config) (*amqp.Connection, error) {
	const op = "rabbitmq.Dial"

	if cfg == nil {
		return nil, fmt.Errorf("%s: config is nil", op)
	}

	uri := cfg.ConnectionString()
	if _, err := amqp.ParseURI(uri); err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok {
			return nil, fmt.Errorf("%s: invalid url: %w", op, urlErr.Err)
		}
		return nil, fmt.Errorf("%s: invalid url: %w", op, err)
	}

	var lastErr error
	for attempt := 1; attempt <= cfg.attempts(); attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%s: %w", op, err)
		}

		conn, err := amqp.DialConfig(uri, amqp.Config{
			Dial: dialContext(ctx),
		})
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s: %w", op, ctx.Err())
		}
		lastErr = err

		if attempt == cfg.attempts() {
			break
		}

		timer := time.NewTimer(cfg.backoff())
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("%s: %w", op, ctx.Err())
		case <-timer.C:
		}
	}

	return nil, fmt.Errorf("%s: after %d attempts: %w", op, cfg.attempts(), lastErr)
}

func dialContext(ctx context.Context) func(network, addr string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		dialer := net.Dialer{Timeout: defaultDialTimeout}
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}

		deadline := time.Now().Add(defaultDialTimeout)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
		if err := conn.SetDeadline(deadline); err != nil {
			_ = conn.Close()
			return nil, err
		}

		return conn, nil
	}
}
