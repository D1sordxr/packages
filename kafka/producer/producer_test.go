package producer

import (
	"context"
	"testing"
	"time"
)

func TestNewProducerAndClose(t *testing.T) {
	t.Parallel()

	p := NewProducer(&Config{
		Brokers:      []string{"127.0.0.1:1"},
		BatchSize:    5,
		BatchTimeout: 100 * time.Millisecond,
	})
	if p.Writer == nil {
		t.Fatal("Writer is nil")
	}
	if p.Writer.BatchSize != 5 || p.Writer.BatchTimeout != 100*time.Millisecond {
		t.Fatalf("unexpected writer config: batchSize=%d batchTimeout=%v", p.Writer.BatchSize, p.Writer.BatchTimeout)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.SendMessage(ctx, "events", []byte("k"), []byte("v")); err == nil {
		t.Fatal("SendMessage with cancelled ctx = nil, want error")
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
}

func TestProducerNilWriterCloseSafe(t *testing.T) {
	t.Parallel()

	if err := (&Producer{}).Close(); err != nil {
		t.Fatalf("Close() on nil writer = %v, want nil", err)
	}
}
