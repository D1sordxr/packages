package rabbitmq

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestDialValidationAndCancellation(t *testing.T) {
	t.Parallel()

	t.Run("nil config", func(t *testing.T) {
		t.Parallel()

		if _, err := Dial(context.Background(), nil); err == nil {
			t.Fatal("Dial(nil) = nil, want error")
		}
	})

	t.Run("invalid url fails fast without leaking password", func(t *testing.T) {
		t.Parallel()

		const secret = "s3cr3t-pass"
		start := time.Now()
		_, err := Dial(context.Background(), &Config{
			URL:             "amqp://user:" + secret + "@bad[host:5672/",
			ConnectAttempts: 5,
			ConnectBackoff:  time.Second,
		})
		if err == nil {
			t.Fatal("Dial(invalid url) = nil, want error")
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Dial(invalid url) took %v, expected immediate failure without retries", elapsed)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked password: %q", err.Error())
		}
	})

	t.Run("pre-cancelled context", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := Dial(ctx, &Config{
			Host:            "127.0.0.1",
			Port:            1,
			ConnectAttempts: 3,
			ConnectBackoff:  time.Second,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Dial(cancelled) = %v, want %v", err, context.Canceled)
		}
	})

	t.Run("context cancels during retry backoff", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := Dial(ctx, &Config{
			Host:            "127.0.0.1",
			Port:            1,
			ConnectAttempts: 5,
			ConnectBackoff:  5 * time.Second,
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Dial() = %v, want %v", err, context.DeadlineExceeded)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Dial() took %v, did not abort promptly on ctx deadline", elapsed)
		}
	})

	t.Run("exhausts attempts on unavailable broker", func(t *testing.T) {
		t.Parallel()

		_, err := Dial(context.Background(), &Config{
			Host:            "127.0.0.1",
			Port:            1,
			ConnectAttempts: 2,
			ConnectBackoff:  10 * time.Millisecond,
		})
		if err == nil || !strings.Contains(err.Error(), "after 2 attempts") {
			t.Fatalf("Dial() = %v, want error mentioning 2 attempts", err)
		}
	})
}

func TestNilConnectionGuards(t *testing.T) {
	t.Parallel()

	if err := (Topology{}).Declare(nil); err == nil {
		t.Fatal("Topology.Declare(nil) = nil, want error")
	}

	if _, err := NewPublisher(nil); err == nil {
		t.Fatal("NewPublisher(nil) = nil, want error")
	}

	comp := NewConnectionComponent(nil)
	if err := comp.Start(context.Background()); !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("ConnectionComponent(nil).Start() = %v, want %v", err, ErrConnectionClosed)
	}
	if err := comp.Shutdown(context.Background()); err != nil {
		t.Fatalf("ConnectionComponent(nil).Shutdown() = %v, want nil", err)
	}

	consumer := NewConsumer(nil, ConsumerConfig{Queue: "q"}, func(context.Context, amqp.Delivery) error {
		return nil
	}, nil)
	if consumer.cfg.Prefetch != defaultPrefetch || !strings.HasPrefix(consumer.cfg.Tag, "q-") {
		t.Fatalf("unexpected defaults: %+v", consumer.cfg)
	}
	if err := consumer.Start(context.Background()); err == nil {
		t.Fatal("Consumer(nil).Start() = nil, want error")
	}
	if err := consumer.Shutdown(context.Background()); err != nil {
		t.Fatalf("Consumer(nil).Shutdown() = %v, want nil", err)
	}

	nilHandlerConsumer := NewConsumer(&amqp.Connection{}, ConsumerConfig{Queue: "q"}, nil, nil)
	if err := nilHandlerConsumer.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "handler is nil") {
		t.Fatalf("Consumer(nil handler).Start() = %v, want handler is nil error", err)
	}
}

func TestConsumerSafeHandleRecoversPanic(t *testing.T) {
	t.Parallel()

	c := NewConsumer(nil, ConsumerConfig{Queue: "q"}, func(context.Context, amqp.Delivery) error {
		panic("boom")
	}, nil)

	err := c.safeHandle(context.Background(), amqp.Delivery{})
	if err == nil || !strings.Contains(err.Error(), "panic: boom") {
		t.Fatalf("safeHandle() = %v, want panic error", err)
	}
}

func TestConfirmChannelLifecycleAndDrain(t *testing.T) {
	t.Parallel()

	t.Run("ack, nack, return+ack, forget", func(t *testing.T) {
		t.Parallel()

		confirms := make(chan amqp.Confirmation)
		returns := make(chan amqp.Return)
		cc := &confirmChannel{pending: make(map[uint64]*pendingPublish)}

		doneListen := make(chan struct{})
		go func() {
			defer close(doneListen)
			cc.listen(confirms, returns)
		}()

		d1, err := cc.register(1)
		if err != nil {
			t.Fatal(err)
		}
		d2, err := cc.register(2)
		if err != nil {
			t.Fatal(err)
		}
		d3, err := cc.register(3)
		if err != nil {
			t.Fatal(err)
		}
		_, err = cc.register(4)
		if err != nil {
			t.Fatal(err)
		}
		cc.forget(4)

		confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
		if err = <-d1; err != nil {
			t.Fatalf("seq 1 = %v, want nil", err)
		}

		confirms <- amqp.Confirmation{DeliveryTag: 2, Ack: false}
		if err = <-d2; !errors.Is(err, ErrNotConfirmed) {
			t.Fatalf("seq 2 = %v, want %v", err, ErrNotConfirmed)
		}

		// Negative/missing header is ignored safely.
		returns <- amqp.Return{Headers: amqp.Table{HeaderPublishSeq: int64(-1)}}
		returns <- amqp.Return{
			ReplyCode: 312,
			ReplyText: "NO_ROUTE",
			Headers:   amqp.Table{HeaderPublishSeq: int64(3)},
		}
		confirms <- amqp.Confirmation{DeliveryTag: 3, Ack: true}
		if err = <-d3; !errors.Is(err, ErrUnroutable) {
			t.Fatalf("seq 3 = %v, want %v", err, ErrUnroutable)
		}

		// Forgotten seq is ignored without blocking.
		confirms <- amqp.Confirmation{DeliveryTag: 4, Ack: true}

		close(returns)
		close(confirms)
		<-doneListen

		if !cc.isClosed() {
			t.Fatal("cc.isClosed() = false after listen exit")
		}
		if _, err = cc.register(5); !errors.Is(err, ErrChannelClosed) {
			t.Fatalf("register after close = %v, want %v", err, ErrChannelClosed)
		}
	})

	t.Run("confirms closing first still drains returns and fails pending", func(t *testing.T) {
		t.Parallel()

		confirms := make(chan amqp.Confirmation)
		returns := make(chan amqp.Return)
		cc := &confirmChannel{pending: make(map[uint64]*pendingPublish)}

		doneListen := make(chan struct{})
		go func() {
			defer close(doneListen)
			cc.listen(confirms, returns)
		}()

		d1, err := cc.register(1)
		if err != nil {
			t.Fatal(err)
		}

		// Close confirms while returns is still open.
		close(confirms)

		select {
		case err = <-d1:
			if !errors.Is(err, ErrChannelClosed) {
				t.Fatalf("pending publish = %v, want %v", err, ErrChannelClosed)
			}
		case <-time.After(time.Second):
			t.Fatal("pending publish was not failed when confirms closed")
		}

		// Sending on unbuffered returns must NOT deadlock.
		select {
		case returns <- amqp.Return{Headers: amqp.Table{HeaderPublishSeq: int64(1)}}:
		case <-time.After(time.Second):
			t.Fatal("listen stopped draining returns after confirms closed")
		}

		close(returns)

		select {
		case <-doneListen:
		case <-time.After(time.Second):
			t.Fatal("listen did not exit after both channels closed")
		}
	})
}

func TestPublisherClosedAndCancelledContext(t *testing.T) {
	t.Parallel()

	p := &Publisher{}
	if err := p.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}

	if err := p.Publish(context.Background(), "ex", "rk", amqp.Publishing{}); !errors.Is(err, ErrChannelClosed) {
		t.Fatalf("Publish after Close = %v, want %v", err, ErrChannelClosed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (&Publisher{}).Publish(ctx, "ex", "rk", amqp.Publishing{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish with cancelled ctx = %v, want %v", err, context.Canceled)
	}
}
