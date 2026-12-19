package consumer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

type recordingLogger struct {
	mu     sync.Mutex
	infos  []string
	errors []string
}

func (l *recordingLogger) Info(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = append(l.infos, msg)
}

func (l *recordingLogger) Error(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, msg)
}

func (l *recordingLogger) errCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.errors)
}

func (l *recordingLogger) infoCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.infos)
}

type noopHandler struct{}

func (noopHandler) Handle(context.Context, kafka.Message) error { return nil }

func TestNewConsumerPanicsOnInvalidConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		cfg   *Config
		topic string
	}{
		{name: "nil config", cfg: nil, topic: "events"},
		{name: "empty brokers", cfg: &Config{}, topic: "events"},
		{name: "empty topic", cfg: &Config{Brokers: []string{"localhost:9092"}}, topic: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected panic, got none")
				}
			}()

			_ = NewConsumer(tt.cfg, tt.topic, noopHandler{}, nil)
		})
	}
}

func TestConsumerConsumeExitsCleanlyOnCancel(t *testing.T) {
	t.Parallel()

	logger := &recordingLogger{}
	c := NewConsumer(&Config{
		Brokers:        []string{"127.0.0.1:1"},
		GroupID:        "test-group",
		CommitInterval: time.Second,
	}, "test-topic", noopHandler{}, logger)
	t.Cleanup(c.Close)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go c.Consume(ctx, &wg)

	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Consume did not exit on ctx cancel")
	}

	if logger.infoCount() == 0 {
		t.Fatal("expected shutdown info log")
	}
	if logger.errCount() != 0 {
		t.Fatalf("unexpected error logs on cancel: %v", logger.errors)
	}
}

func TestConsumerConsumeExitsCleanlyOnClose(t *testing.T) {
	t.Parallel()

	logger := &recordingLogger{}
	c := NewConsumer(&Config{
		Brokers: []string{"127.0.0.1:1"},
	}, "test-topic", noopHandler{}, logger)

	c.Close()

	done := make(chan struct{})
	go func() {
		c.Consume(context.Background(), nil)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Consume spun on closed reader instead of exiting on io.EOF")
	}

	if logger.errCount() != 0 {
		t.Fatalf("unexpected error logs on closed reader: %v", logger.errors)
	}
}

func TestConsumerNilLoggerAndNilReaderSafe(t *testing.T) {
	t.Parallel()

	c := NewConsumer(&Config{Brokers: []string{"127.0.0.1:1"}}, "events", noopHandler{}, nil)
	c.Close()

	(&Consumer{}).Close()
}
