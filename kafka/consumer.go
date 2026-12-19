package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	kgo "github.com/segmentio/kafka-go"
)

const (
	defaultErrorBackoff  = 500 * time.Millisecond
	defaultCommitTimeout = 5 * time.Second
)

// Logger is what Consumer needs to report background failures.
// *slog.Logger satisfies it as is.
type Logger interface {
	Error(msg string, args ...any)
}

type noopLogger struct{}

func (noopLogger) Error(string, ...any) {}

// Handler processes a Kafka message. When ConsumerConfig.GroupID is set, the
// message offset is committed only when Handler returns nil.
type Handler func(ctx context.Context, msg kgo.Message) error

// ConsumerConfig holds reader settings. Brokers and Topic are required; zero
// values for the remaining fields keep the kafka-go defaults (except
// ErrorBackoff, which defaults to 500ms).
type ConsumerConfig struct {
	Brokers        []string      `yaml:"brokers"`
	Topic          string        `yaml:"topic"`
	GroupID        string        `yaml:"group_id"`
	CommitInterval time.Duration `yaml:"commit_interval"`
	StartOffset    int64         `yaml:"start_offset"`
	ErrorBackoff   time.Duration `yaml:"error_backoff"`
}

type messageReader interface {
	FetchMessage(ctx context.Context) (kgo.Message, error)
	CommitMessages(ctx context.Context, msgs ...kgo.Message) error
	Close() error
}

// Consumer reads messages from a Kafka topic and passes them to a Handler.
// It implements app.Component: Start blocks until ctx is cancelled or Shutdown
// is called; a message already fetched is handled and committed before Start
// returns.
type Consumer struct {
	cfg     ConsumerConfig
	reader  messageReader
	handler Handler
	log     Logger

	mu       sync.Mutex
	started  bool
	stopped  bool
	cancel   context.CancelFunc
	finished chan struct{}

	closeOnce      sync.Once
	readerCloseErr error
}

func NewConsumer(cfg ConsumerConfig, handler Handler, log Logger) (*Consumer, error) {
	const op = "kafka.NewConsumer"

	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("%s: brokers are required", op)
	}
	if cfg.Topic == "" {
		return nil, fmt.Errorf("%s: topic is required", op)
	}
	if handler == nil {
		return nil, fmt.Errorf("%s: handler is nil", op)
	}

	cfg.Brokers = slices.Clone(cfg.Brokers)
	if cfg.ErrorBackoff <= 0 {
		cfg.ErrorBackoff = defaultErrorBackoff
	}
	if log == nil {
		log = noopLogger{}
	}

	reader := kgo.NewReader(kgo.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		Topic:          cfg.Topic,
		CommitInterval: cfg.CommitInterval,
		StartOffset:    cfg.StartOffset,
	})

	return &Consumer{
		cfg:      cfg,
		reader:   reader,
		handler:  handler,
		log:      log,
		finished: make(chan struct{}),
	}, nil
}

func (c *Consumer) Start(ctx context.Context) error {
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.started = true
	c.cancel = cancelRun
	c.mu.Unlock()

	defer close(c.finished)
	defer func() { _ = c.closeReader() }()

	// Handlers get a context detached from Start's ctx so an in-flight message
	// finishes and commits cleanly during shutdown.
	handleCtx := context.WithoutCancel(ctx)

	for {
		if runCtx.Err() != nil {
			return nil
		}

		msg, err := c.reader.FetchMessage(runCtx)
		if err != nil {
			if runCtx.Err() != nil || errors.Is(err, io.EOF) {
				return nil
			}
			c.log.Error("kafka fetch message failed", "topic", c.cfg.Topic, "error", err.Error())

			timer := time.NewTimer(c.cfg.ErrorBackoff)
			select {
			case <-timer.C:
			case <-runCtx.Done():
				timer.Stop()
				return nil
			}
			continue
		}

		if err = c.safeHandle(handleCtx, msg); err != nil {
			c.log.Error("kafka handler failed",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err.Error())
			continue
		}

		if c.cfg.GroupID != "" {
			c.commit(handleCtx, msg)
		}
	}
}

func (c *Consumer) safeHandle(ctx context.Context, msg kgo.Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()

	return c.handler(ctx, msg)
}

func (c *Consumer) commit(ctx context.Context, msg kgo.Message) {
	commitCtx, cancel := context.WithTimeout(ctx, defaultCommitTimeout)
	defer cancel()

	if err := c.reader.CommitMessages(commitCtx, msg); err != nil {
		c.log.Error("kafka commit failed",
			"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err.Error())
	}
}

func (c *Consumer) closeReader() error {
	c.closeOnce.Do(func() {
		if c.reader != nil {
			c.readerCloseErr = c.reader.Close()
		}
	})

	return c.readerCloseErr
}

// Shutdown stops fetching new messages, waits within ctx for any in-flight
// message to finish, and closes the underlying reader.
func (c *Consumer) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	c.stopped = true
	cancel := c.cancel
	started := c.started
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if !started {
		return c.closeReader()
	}

	select {
	case <-c.finished:
		return c.closeReader()
	case <-ctx.Done():
		return fmt.Errorf("kafka.Consumer.Shutdown: %w", ctx.Err())
	}
}
