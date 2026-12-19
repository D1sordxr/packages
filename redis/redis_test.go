package redis_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/D1sordxr/packages/redis"
)

// Integration tests: they run only when a Redis address is set.
const addrEnv = "PACKAGES_TEST_REDIS_ADDR"

func TestNewClientAndComponent(t *testing.T) {
	addr := os.Getenv(addrEnv)
	if addr == "" {
		t.Skipf("%s is not set", addrEnv)
	}

	client, err := redis.NewClient(context.Background(), &redis.Config{Addr: addr})
	if err != nil {
		t.Fatalf("NewClient() = %v", err)
	}

	comp := redis.NewClientComponent(client, slog.New(slog.DiscardHandler), 10*time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- comp.Start(context.Background()) }()

	time.Sleep(30 * time.Millisecond)
	if err = comp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if err = <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
	if err = client.Ping(context.Background()).Err(); err == nil {
		t.Fatal("client still usable after Shutdown")
	}
}

func TestNewClientFailsWhenUnavailable(t *testing.T) {
	t.Parallel()

	_, err := redis.NewClient(context.Background(), &redis.Config{
		Addr:           "127.0.0.1:1",
		ConnectTimeout: 200 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("NewClient() = nil, want error")
	}
}

func TestNewClientNilConfig(t *testing.T) {
	t.Parallel()

	if _, err := redis.NewClient(context.Background(), nil); err == nil {
		t.Fatal("NewClient(nil) = nil, want error")
	}
}

// startFakeRESP starts a minimal RESP server replying to commands with reply.
func startFakeRESP(t *testing.T, handler func(cmd string) string) string {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					cmd, err := readRESPCommand(r)
					if err != nil {
						return
					}
					if _, err := io.WriteString(c, handler(cmd)); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	return ln.Addr().String()
}

func readRESPCommand(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "*") {
		return strings.ToUpper(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return "", err
	}
	var parts []string
	for range n {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(lenLine, "$")))
		if err != nil {
			return "", err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		parts = append(parts, string(buf[:size]))
	}
	if len(parts) == 0 {
		return "", nil
	}
	return strings.ToUpper(parts[0]), nil
}

func TestNewClientWithFakeRESPServer(t *testing.T) {
	t.Parallel()

	t.Run("succeeds on PONG", func(t *testing.T) {
		t.Parallel()

		addr := startFakeRESP(t, func(cmd string) string {
			switch cmd {
			case "HELLO":
				return "-ERR unknown command 'HELLO'\r\n"
			case "PING":
				return "+PONG\r\n"
			default:
				return "+OK\r\n"
			}
		})

		client, err := redis.NewClient(context.Background(), &redis.Config{
			Addr:           addr,
			ConnectTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewClient() = %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })
	})

	t.Run("fails on PING error", func(t *testing.T) {
		t.Parallel()

		addr := startFakeRESP(t, func(string) string {
			return "-ERR auth required\r\n"
		})

		if _, err := redis.NewClient(context.Background(), &redis.Config{
			Addr:           addr,
			ConnectTimeout: 2 * time.Second,
		}); err == nil {
			t.Fatal("NewClient() = nil, want error")
		}
	})
}

type stubRedisClient struct {
	goredis.UniversalClient
	pingFn   func(ctx context.Context) error
	closeErr error
	closed   atomic.Int32
}

func (s *stubRedisClient) Ping(ctx context.Context) *goredis.StatusCmd {
	cmd := goredis.NewStatusCmd(ctx)
	if s.pingFn != nil {
		if err := s.pingFn(ctx); err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd.SetVal("PONG")
	return cmd
}

func (s *stubRedisClient) Close() error {
	s.closed.Add(1)
	return s.closeErr
}

type recordingLogger struct {
	mu     sync.Mutex
	errors []string
}

func (l *recordingLogger) Error(msg string, _ ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, msg)
}

func (l *recordingLogger) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.errors)
}

func TestClientComponentHealthChecksAndShutdown(t *testing.T) {
	t.Parallel()

	t.Run("logs ping failures and closes once", func(t *testing.T) {
		t.Parallel()

		var pings atomic.Int32
		pinged := make(chan struct{}, 1)
		stub := &stubRedisClient{
			pingFn: func(context.Context) error {
				if pings.Add(1) == 1 {
					select {
					case pinged <- struct{}{}:
					default:
					}
				}
				return errors.New("connection lost")
			},
		}
		logger := &recordingLogger{}

		comp := redis.NewClientComponent(stub, logger, 5*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- comp.Start(context.Background()) }()

		<-pinged
		time.Sleep(15 * time.Millisecond)

		if err := comp.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if err := comp.Shutdown(context.Background()); err != nil {
			t.Fatalf("second Shutdown() = %v", err)
		}
		if err := <-done; err != nil {
			t.Fatalf("Start() = %v", err)
		}

		if stub.closed.Load() != 1 {
			t.Fatalf("Close() called %d times, want 1", stub.closed.Load())
		}
		if logger.count() == 0 {
			t.Fatal("expected health check failure to be logged")
		}
	})

	t.Run("shutdown cancels in-flight ping without logging error", func(t *testing.T) {
		t.Parallel()

		inPing := make(chan struct{})
		var inPingOnce sync.Once
		stub := &stubRedisClient{
			pingFn: func(ctx context.Context) error {
				inPingOnce.Do(func() { close(inPing) })
				<-ctx.Done()
				return ctx.Err()
			},
		}
		logger := &recordingLogger{}

		comp := redis.NewClientComponent(stub, logger, 5*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- comp.Start(context.Background()) }()

		<-inPing

		start := time.Now()
		if err := comp.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Start() = %v", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("Start() did not cancel in-flight ping promptly on Shutdown")
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Shutdown waited %v instead of cancelling ping immediately", elapsed)
		}
		if logger.count() != 0 {
			t.Fatalf("logged %d errors during graceful shutdown, want 0", logger.count())
		}
	})

	t.Run("nil client and nil logger are safe", func(t *testing.T) {
		t.Parallel()

		comp := redis.NewClientComponent(nil, nil, 0)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := comp.Start(ctx); err != nil {
			t.Fatalf("Start() = %v", err)
		}
		if err := comp.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
	})
}
