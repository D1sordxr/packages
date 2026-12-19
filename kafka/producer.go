// Package kafka provides a Kafka producer and an app.Component consumer
// built on github.com/segmentio/kafka-go.
package kafka

import (
	"context"
	"fmt"
	"slices"
	"time"

	kgo "github.com/segmentio/kafka-go"
)

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kgo.Message) error
	Close() error
}

// ProducerConfig holds writer settings. Brokers is required; zero values for
// the remaining fields keep the kafka-go defaults.
type ProducerConfig struct {
	Brokers      []string         `yaml:"brokers"`
	BatchSize    int              `yaml:"batch_size"`
	BatchTimeout time.Duration    `yaml:"batch_timeout"`
	WriteTimeout time.Duration    `yaml:"write_timeout"`
	RequiredAcks kgo.RequiredAcks `yaml:"required_acks"`
}

// Producer writes messages to Kafka. It is safe for concurrent use.
type Producer struct {
	writer messageWriter
}

func NewProducer(cfg ProducerConfig) (*Producer, error) {
	const op = "kafka.NewProducer"

	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("%s: brokers are required", op)
	}

	brokers := slices.Clone(cfg.Brokers)
	writer := &kgo.Writer{
		Addr:         kgo.TCP(brokers...),
		Balancer:     &kgo.LeastBytes{},
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		WriteTimeout: cfg.WriteTimeout,
		RequiredAcks: cfg.RequiredAcks,
	}

	return &Producer{writer: writer}, nil
}

// Publish writes a single message to topic.
func (p *Producer) Publish(ctx context.Context, topic string, key, value []byte) error {
	return p.PublishMessages(ctx, kgo.Message{
		Topic: topic,
		Key:   key,
		Value: value,
	})
}

// PublishMessages writes one or more messages to Kafka.
func (p *Producer) PublishMessages(ctx context.Context, msgs ...kgo.Message) error {
	const op = "kafka.Producer.PublishMessages"

	if len(msgs) == 0 {
		return nil
	}
	if p.writer == nil {
		return fmt.Errorf("%s: writer is nil", op)
	}

	if err := p.writer.WriteMessages(ctx, msgs...); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	return nil
}

func (p *Producer) Close() error {
	if p.writer == nil {
		return nil
	}

	return p.writer.Close()
}
