package postgres

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultHealthInterval = 20 * time.Second
	healthTimeout         = time.Second
)

// Logger is what PoolComponent needs to report failed health checks.
// *slog.Logger satisfies it as is.
type Logger interface {
	Error(msg string, args ...any)
}

// PoolComponent ties the pool to the application lifecycle (app.Component):
// while running it pings the database periodically, on shutdown it closes the pool.
// Register it before the components that use the database: app stops
// components in reverse order, so the pool is closed last.
type PoolComponent struct {
	pool     *pgxpool.Pool
	log      Logger
	interval time.Duration

	mu       sync.Mutex
	stopped  bool
	cancel   context.CancelFunc
	stopOnce sync.Once
}

// NewPoolComponent creates a PoolComponent. A non-positive interval means
// the default one (20s).
func NewPoolComponent(pool *pgxpool.Pool, log Logger, interval time.Duration) *PoolComponent {
	if interval <= 0 {
		interval = defaultHealthInterval
	}

	return &PoolComponent{
		pool:     pool,
		log:      log,
		interval: interval,
	}
}

func (c *PoolComponent) Start(ctx context.Context) error {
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
			if c.pool == nil {
				continue
			}
			if err := c.ping(runCtx); err != nil && runCtx.Err() == nil && c.log != nil {
				c.log.Error("postgres health check failed", "error", err.Error())
			}
		case <-runCtx.Done():
			return nil
		}
	}
}

func (c *PoolComponent) Shutdown(context.Context) error {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.stopped = true
		cancel := c.cancel
		c.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if c.pool != nil {
			c.pool.Close()
		}
	})

	return nil
}

func (c *PoolComponent) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()

	return c.pool.Ping(pingCtx)
}
