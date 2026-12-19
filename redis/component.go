package redis

import (
	"context"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultHealthInterval = 20 * time.Second
	healthTimeout         = time.Second
)

// Logger is what ClientComponent needs to report failed health checks.
// *slog.Logger satisfies it as is.
type Logger interface {
	Error(msg string, args ...any)
}

// ClientComponent ties the client to the application lifecycle (app.Component):
// while running it pings Redis periodically, on shutdown it closes the client.
// Register it before the components that use Redis: app stops components in
// reverse order, so the client is closed last.
type ClientComponent struct {
	client   goredis.UniversalClient
	log      Logger
	interval time.Duration

	mu       sync.Mutex
	stopped  bool
	cancel   context.CancelFunc
	stopOnce sync.Once
}

// NewClientComponent creates a ClientComponent. A non-positive interval means
// the default one (20s).
func NewClientComponent(client goredis.UniversalClient, log Logger, interval time.Duration) *ClientComponent {
	if interval <= 0 {
		interval = defaultHealthInterval
	}

	return &ClientComponent{
		client:   client,
		log:      log,
		interval: interval,
	}
}

func (c *ClientComponent) Start(ctx context.Context) error {
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.cancel = cancelRun
	c.mu.Unlock()

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if c.client == nil {
				continue
			}
			if err := c.ping(runCtx); err != nil && runCtx.Err() == nil && c.log != nil {
				c.log.Error("redis health check failed", "error", err.Error())
			}
		case <-runCtx.Done():
			return nil
		}
	}
}

func (c *ClientComponent) Shutdown(context.Context) error {
	var err error
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.stopped = true
		cancel := c.cancel
		c.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if c.client != nil {
			err = c.client.Close()
		}
	})

	return err
}

func (c *ClientComponent) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()

	return c.client.Ping(pingCtx).Err()
}
