package consumer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type noopLogger struct{}

func (noopLogger) Info(string)  {}
func (noopLogger) Error(string) {}

type Config struct {
	Brokers        []string      `yaml:"brokers" binding:"required"`
	GroupID        string        `yaml:"group_id"`
	CommitInterval time.Duration `yaml:"commit_interval" env-default:"1000ms"`
}

type Handler interface {
	Handle(ctx context.Context, msg kafka.Message) error
}

type Logger interface {
	Info(msg string)
	Error(msg string)
}

type Consumer struct {
	Reader  *kafka.Reader
	Handler Handler
	log     Logger
}

func NewConsumer(config *Config, topic string, handler Handler, log Logger) *Consumer {
	if config == nil || len(config.Brokers) == 0 || topic == "" {
		panic("invalid config data")
	}
	if log == nil {
		log = noopLogger{}
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        config.Brokers,
		GroupID:        config.GroupID,
		Topic:          topic,
		CommitInterval: config.CommitInterval,
	})

	return &Consumer{
		Reader:  reader,
		Handler: handler,
		log:     log,
	}
}

// Consume method reads and handles message from kafka
// Prefer using in goroutine
func (c *Consumer) Consume(ctx context.Context, wg *sync.WaitGroup) {
	if wg != nil {
		defer wg.Done()
	}
	defer c.logInfo("Consumer shutting down...")

	for {
		select {
		case <-ctx.Done():
			return
		default:
			m, err := c.Reader.ReadMessage(ctx)
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					return
				}
				c.logError(fmt.Sprintf("error reading message: %v", err))
				continue
			}

			if err = c.Handler.Handle(ctx, m); err != nil {
				c.logError(fmt.Sprintf("error processing message: %v", err))
			}
		}
	}
}

func (c *Consumer) Close() {
	if c.Reader == nil {
		return
	}
	if err := c.Reader.Close(); err != nil {
		c.logError(fmt.Sprintf("error closing kafka reader: %v", err))
	}
}

func (c *Consumer) logInfo(msg string) {
	if c.log != nil {
		c.log.Info(msg)
	}
}

func (c *Consumer) logError(msg string) {
	if c.log != nil {
		c.log.Error(msg)
	}
}
