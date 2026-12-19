package kafka

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kgo "github.com/segmentio/kafka-go"

	"github.com/D1sordxr/packages/app"
)

var _ app.Component = (*Consumer)(nil)

type stubWriter struct {
	mu       sync.Mutex
	written  []kgo.Message
	writeErr error
	closeErr error
	closed   int
}

func (w *stubWriter) WriteMessages(_ context.Context, msgs ...kgo.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.writeErr != nil {
		return w.writeErr
	}
	w.written = append(w.written, msgs...)
	return nil
}

func (w *stubWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed++
	return w.closeErr
}

type stubReader struct {
	fetchFn   func(ctx context.Context) (kgo.Message, error)
	commitFn  func(ctx context.Context, msgs ...kgo.Message) error
	closeErr  error
	closedCnt atomic.Int32
}

func (r *stubReader) FetchMessage(ctx context.Context) (kgo.Message, error) {
	return r.fetchFn(ctx)
}

func (r *stubReader) CommitMessages(ctx context.Context, msgs ...kgo.Message) error {
	if r.commitFn != nil {
		return r.commitFn(ctx, msgs...)
	}
	return nil
}

func (r *stubReader) Close() error {
	r.closedCnt.Add(1)
	return r.closeErr
}

type recordingLogger struct {
	mu   sync.Mutex
	msgs []string
}

func (l *recordingLogger) Error(msg string, _ ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs = append(l.msgs, msg)
}

func (l *recordingLogger) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.msgs)
}

func TestProducer(t *testing.T) {
	t.Parallel()

	t.Run("rejects empty brokers", func(t *testing.T) {
		t.Parallel()

		if _, err := NewProducer(ProducerConfig{}); err == nil {
			t.Fatal("NewProducer(empty) = nil, want error")
		}
	})

	t.Run("real constructor and close", func(t *testing.T) {
		t.Parallel()

		brokers := []string{"127.0.0.1:1"}
		p, err := NewProducer(ProducerConfig{
			Brokers:      brokers,
			BatchSize:    5,
			BatchTimeout: 50 * time.Millisecond,
			WriteTimeout: time.Second,
			RequiredAcks: kgo.RequireOne,
		})
		if err != nil {
			t.Fatalf("NewProducer() = %v", err)
		}
		brokers[0] = "mutated:1"

		if err = p.PublishMessages(context.Background()); err != nil {
			t.Fatalf("PublishMessages(empty) = %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err = p.Publish(ctx, "events", []byte("k"), []byte("v")); err == nil {
			t.Fatal("Publish(cancelled) = nil, want error")
		}

		if err = p.Close(); err != nil {
			t.Fatalf("Close() = %v", err)
		}
	})

	t.Run("publish and error wrapping", func(t *testing.T) {
		t.Parallel()

		w := &stubWriter{}
		p := &Producer{writer: w}

		if err := p.Publish(context.Background(), "orders", []byte("k1"), []byte("v1")); err != nil {
			t.Fatalf("Publish() = %v", err)
		}
		if len(w.written) != 1 || w.written[0].Topic != "orders" || string(w.written[0].Value) != "v1" {
			t.Fatalf("written = %+v", w.written)
		}

		boom := errors.New("broker down")
		w.writeErr = boom
		if err := p.Publish(context.Background(), "orders", nil, []byte("v2")); !errors.Is(err, boom) {
			t.Fatalf("Publish() = %v, want %v", err, boom)
		}

		if err := p.Close(); err != nil {
			t.Fatalf("Close() = %v", err)
		}
		if w.closed != 1 {
			t.Fatalf("closed = %d, want 1", w.closed)
		}
	})

	t.Run("nil writer safety", func(t *testing.T) {
		t.Parallel()

		p := &Producer{}
		if err := p.Publish(context.Background(), "t", nil, []byte("v")); err == nil {
			t.Fatal("Publish on nil writer = nil, want error")
		}
		if err := p.Close(); err != nil {
			t.Fatalf("Close on nil writer = %v", err)
		}
	})
}

func TestNewConsumerValidation(t *testing.T) {
	t.Parallel()

	noop := func(context.Context, kgo.Message) error { return nil }

	tests := []struct {
		name    string
		cfg     ConsumerConfig
		handler Handler
	}{
		{name: "empty brokers", cfg: ConsumerConfig{Topic: "t"}, handler: noop},
		{name: "empty topic", cfg: ConsumerConfig{Brokers: []string{"127.0.0.1:9092"}}, handler: noop},
		{name: "nil handler", cfg: ConsumerConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "t"}, handler: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if _, err := NewConsumer(tt.cfg, tt.handler, nil); err == nil {
				t.Fatal("NewConsumer() = nil, want error")
			}
		})
	}

	c, err := NewConsumer(ConsumerConfig{
		Brokers: []string{"127.0.0.1:1"},
		Topic:   "events",
	}, noop, nil)
	if err != nil {
		t.Fatalf("NewConsumer() = %v", err)
	}
	if c.cfg.ErrorBackoff != defaultErrorBackoff {
		t.Fatalf("ErrorBackoff = %v, want %v", c.cfg.ErrorBackoff, defaultErrorBackoff)
	}
	if err = c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
}

func TestConsumerHandlesCommitsRecoversAndExits(t *testing.T) {
	t.Parallel()

	msgs := []kgo.Message{
		{Topic: "events", Partition: 0, Offset: 1, Value: []byte("ok")},
		{Topic: "events", Partition: 0, Offset: 2, Value: []byte("fail")},
		{Topic: "events", Partition: 0, Offset: 3, Value: []byte("panic")},
		{Topic: "events", Partition: 0, Offset: 4, Value: []byte("ok2")},
	}

	var idx atomic.Int32
	var committed []int64
	commitErr := errors.New("commit failed")
	logger := &recordingLogger{}

	r := &stubReader{
		fetchFn: func(context.Context) (kgo.Message, error) {
			i := int(idx.Add(1)) - 1
			if i == 0 {
				// Simulate one transient fetch error first.
				return kgo.Message{}, errors.New("transient broker error")
			}
			msgIdx := i - 1
			if msgIdx >= len(msgs) {
				return kgo.Message{}, io.EOF
			}
			return msgs[msgIdx], nil
		},
		commitFn: func(_ context.Context, ms ...kgo.Message) error {
			for _, m := range ms {
				committed = append(committed, m.Offset)
				if m.Offset == 4 {
					return commitErr
				}
			}
			return nil
		},
	}

	var handled []string
	c := &Consumer{
		cfg:      ConsumerConfig{Topic: "events", GroupID: "g1", ErrorBackoff: 5 * time.Millisecond},
		reader:   r,
		log:      logger,
		finished: make(chan struct{}),
		handler: func(_ context.Context, m kgo.Message) error {
			val := string(m.Value)
			handled = append(handled, val)
			switch val {
			case "fail":
				return errors.New("handler error")
			case "panic":
				panic("boom")
			default:
				return nil
			}
		},
	}

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start() = %v", err)
	}

	wantHandled := []string{"ok", "fail", "panic", "ok2"}
	if !slices.Equal(handled, wantHandled) {
		t.Fatalf("handled = %v, want %v", handled, wantHandled)
	}
	// Only offsets 1 and 4 succeeded; 2 (error) and 3 (panic) must NOT be committed.
	wantCommitted := []int64{1, 4}
	if !slices.Equal(committed, wantCommitted) {
		t.Fatalf("committed = %v, want %v", committed, wantCommitted)
	}
	if r.closedCnt.Load() != 1 {
		t.Fatalf("Close() called %d times, want 1", r.closedCnt.Load())
	}

	logs := strings.Join(logger.snapshot(), " | ")
	for _, substr := range []string{"fetch message failed", "handler failed", "commit failed"} {
		if !strings.Contains(logs, substr) {
			t.Errorf("logs %q missing %q", logs, substr)
		}
	}
}

func TestConsumerNoGroupIDDoesNotCommit(t *testing.T) {
	t.Parallel()

	var sent atomic.Bool
	commitCalled := false
	r := &stubReader{
		fetchFn: func(context.Context) (kgo.Message, error) {
			if sent.CompareAndSwap(false, true) {
				return kgo.Message{Topic: "events", Offset: 1}, nil
			}
			return kgo.Message{}, io.EOF
		},
		commitFn: func(context.Context, ...kgo.Message) error {
			commitCalled = true
			return nil
		},
	}

	c := &Consumer{
		cfg:      ConsumerConfig{Topic: "events", ErrorBackoff: 5 * time.Millisecond},
		reader:   r,
		log:      noopLogger{},
		finished: make(chan struct{}),
		handler:  func(context.Context, kgo.Message) error { return nil },
	}

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start() = %v", err)
	}
	if commitCalled {
		t.Fatal("CommitMessages called when GroupID is empty")
	}
}

func TestConsumerShutdownWaitsForInFlightAndRespectsDeadline(t *testing.T) {
	t.Parallel()

	t.Run("waits for in-flight message and commits", func(t *testing.T) {
		t.Parallel()

		inHandler := make(chan struct{})
		release := make(chan struct{})
		var committed atomic.Bool
		var handlerCtxErr error

		var sent atomic.Bool
		r := &stubReader{
			fetchFn: func(ctx context.Context) (kgo.Message, error) {
				if sent.CompareAndSwap(false, true) {
					return kgo.Message{Topic: "events", Offset: 7}, nil
				}
				<-ctx.Done()
				return kgo.Message{}, ctx.Err()
			},
			commitFn: func(ctx context.Context, _ ...kgo.Message) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				committed.Store(true)
				return nil
			},
		}

		c := &Consumer{
			cfg:      ConsumerConfig{Topic: "events", GroupID: "g1", ErrorBackoff: time.Second},
			reader:   r,
			log:      noopLogger{},
			finished: make(chan struct{}),
			handler: func(ctx context.Context, _ kgo.Message) error {
				close(inHandler)
				<-release
				handlerCtxErr = ctx.Err()
				return nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.Start(ctx) }()

		<-inHandler
		cancel()

		shutdownDone := make(chan error, 1)
		go func() { shutdownDone <- c.Shutdown(context.Background()) }()

		select {
		case err := <-shutdownDone:
			t.Fatalf("Shutdown returned early (%v) before in-flight message finished", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(release)

		if err := <-shutdownDone; err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if err := <-done; err != nil {
			t.Fatalf("Start() = %v", err)
		}
		if handlerCtxErr != nil {
			t.Fatalf("handler ctx was cancelled: %v", handlerCtxErr)
		}
		if !committed.Load() {
			t.Fatal("in-flight message was not committed")
		}
	})

	t.Run("shutdown respects ctx deadline", func(t *testing.T) {
		t.Parallel()

		inHandler := make(chan struct{})
		release := make(chan struct{})
		defer close(release)

		var sent atomic.Bool
		r := &stubReader{
			fetchFn: func(ctx context.Context) (kgo.Message, error) {
				if sent.CompareAndSwap(false, true) {
					return kgo.Message{Topic: "events", Offset: 1}, nil
				}
				<-ctx.Done()
				return kgo.Message{}, ctx.Err()
			},
		}

		c := &Consumer{
			cfg:      ConsumerConfig{Topic: "events", ErrorBackoff: time.Second},
			reader:   r,
			log:      noopLogger{},
			finished: make(chan struct{}),
			handler: func(context.Context, kgo.Message) error {
				close(inHandler)
				<-release
				return nil
			},
		}

		done := make(chan error, 1)
		go func() { done <- c.Start(context.Background()) }()
		<-inHandler

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()

		if err := c.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown() = %v, want %v", err, context.DeadlineExceeded)
		}
	})

	t.Run("shutdown cancels error backoff promptly", func(t *testing.T) {
		t.Parallel()

		failed := make(chan struct{}, 1)
		r := &stubReader{
			fetchFn: func(context.Context) (kgo.Message, error) {
				select {
				case failed <- struct{}{}:
				default:
				}
				return kgo.Message{}, errors.New("broker down")
			},
		}

		c := &Consumer{
			cfg:      ConsumerConfig{Topic: "events", ErrorBackoff: 10 * time.Second},
			reader:   r,
			log:      noopLogger{},
			finished: make(chan struct{}),
			handler:  func(context.Context, kgo.Message) error { return nil },
		}

		done := make(chan error, 1)
		go func() { done <- c.Start(context.Background()) }()
		<-failed

		start := time.Now()
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if err := <-done; err != nil {
			t.Fatalf("Start() = %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Shutdown took %v instead of interrupting ErrorBackoff", elapsed)
		}
	})

	t.Run("shutdown before start prevents fetching", func(t *testing.T) {
		t.Parallel()

		fetchCalled := false
		r := &stubReader{
			fetchFn: func(context.Context) (kgo.Message, error) {
				fetchCalled = true
				return kgo.Message{}, io.EOF
			},
		}

		c := &Consumer{
			cfg:      ConsumerConfig{Topic: "events", ErrorBackoff: time.Second},
			reader:   r,
			log:      noopLogger{},
			finished: make(chan struct{}),
			handler:  func(context.Context, kgo.Message) error { return nil },
		}

		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
		if err := c.Start(context.Background()); err != nil {
			t.Fatalf("Start() = %v", err)
		}
		if fetchCalled {
			t.Fatal("FetchMessage called after Shutdown")
		}
		if r.closedCnt.Load() != 1 {
			t.Fatalf("Close() called %d times, want 1", r.closedCnt.Load())
		}
	})
}
