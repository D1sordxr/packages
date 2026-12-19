package postgres

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

const dsnEnv = "PACKAGES_TEST_POSTGRES_DSN"

func TestNewPoolAndPoolComponentIntegration(t *testing.T) {
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		t.Skipf("%s is not set", dsnEnv)
	}

	pool, err := NewPool(context.Background(), &Config{
		DSN:            dsn,
		MaxConns:       4,
		ConnectTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool() = %v", err)
	}

	comp := NewPoolComponent(pool, slog.New(slog.DiscardHandler), 10*time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- comp.Start(context.Background()) }()

	time.Sleep(35 * time.Millisecond)

	if err = comp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if err = <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
	if err = pool.Ping(context.Background()); err == nil {
		t.Fatal("pool still usable after Shutdown")
	}
}

func TestNewPoolValidationAndErrors(t *testing.T) {
	t.Parallel()

	if _, err := NewPool(context.Background(), nil); err == nil {
		t.Fatal("NewPool(nil) = nil, want error")
	}

	if _, err := NewPool(context.Background(), &Config{DSN: "://bad-dsn"}); err == nil {
		t.Fatal("NewPool(bad dsn) = nil, want error")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := NewPool(ctx, &Config{
		Host:            "127.0.0.1",
		Port:            1,
		Database:        "test",
		User:            "test",
		SSLMode:         "disable",
		MaxConns:        2,
		MinConns:        1,
		MaxConnLifetime: time.Minute,
		MaxConnIdleTime: time.Minute,
		ConnectTimeout:  100 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("NewPool(cancelled) = nil, want error")
	}
}

func TestPoolComponentLifecycle(t *testing.T) {
	t.Parallel()

	comp := NewPoolComponent(nil, nil, 0)
	if comp.interval != defaultHealthInterval {
		t.Fatalf("interval = %v, want %v", comp.interval, defaultHealthInterval)
	}

	// Start exits on ctx cancellation.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- comp.Start(ctx) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start() after cancel = %v, want nil", err)
	}

	// Start exits on Shutdown, and double Shutdown is safe.
	comp2 := NewPoolComponent(nil, nil, 5*time.Millisecond)
	done2 := make(chan error, 1)
	go func() { done2 <- comp2.Start(context.Background()) }()

	if err := comp2.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	if err := comp2.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown() = %v, want nil", err)
	}
	if err := <-done2; err != nil {
		t.Fatalf("Start() after Shutdown = %v, want nil", err)
	}
}
