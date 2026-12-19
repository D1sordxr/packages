// Package app manages the application lifecycle as a set of Components.
package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

const defaultShutdownTimeout = 15 * time.Second

var ErrShutdownTimeout = errors.New("timed out waiting for components to stop")

type noopLogger struct{}

func (noopLogger) Info(string, ...any)  {}
func (noopLogger) Error(string, ...any) {}

type Option func(*App)

func WithShutdownTimeout(d time.Duration) Option {
	return func(a *App) {
		if d > 0 {
			a.shutdownTimeout = d
		}
	}
}

// App starts components concurrently and stops them in reverse order when
// ctx is cancelled, when any component fails, or when all of them have exited.
type App struct {
	log             Logger
	components      []Component
	shutdownTimeout time.Duration
}

func New(log Logger, components ...Component) *App {
	if log == nil {
		log = noopLogger{}
	}

	filtered := make([]Component, 0, len(components))
	for _, c := range components {
		if c != nil {
			filtered = append(filtered, c)
		}
	}

	return &App{
		log:             log,
		components:      filtered,
		shutdownTimeout: defaultShutdownTimeout,
	}
}

func (a *App) With(opts ...Option) *App {
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a
}

func (a *App) Run(ctx context.Context) error {
	a.log.Info("App starting", "components", len(a.components))

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		runErrs  []error
		failed   = make(chan struct{})
		failOnce sync.Once
	)

	for _, component := range a.components {
		c := component
		wg.Go(func() {
			if err := c.Start(runCtx); err != nil {
				errMu.Lock()
				runErrs = append(runErrs, fmt.Errorf("component %T: %w", c, err))
				errMu.Unlock()

				cancelRun()
				failOnce.Do(func() { close(failed) })
			}
		})
	}

	stopped := make(chan struct{})
	go func() {
		wg.Wait()
		close(stopped)
	}()

	var drained bool
	select {
	case <-stopped:
		drained = true
		errMu.Lock()
		err := errors.Join(runErrs...)
		errMu.Unlock()
		if err != nil {
			a.log.Error("App component failed", "error", err.Error())
		} else {
			a.log.Info("All app components stopped on their own")
		}
	case <-failed:
		errMu.Lock()
		err := errors.Join(runErrs...)
		errMu.Unlock()
		a.log.Error("App component failed", "error", err.Error())
	case <-ctx.Done():
		a.log.Info("App received a terminate signal")
	}

	shutdownErr := a.shutdown(ctx, stopped, drained)

	errMu.Lock()
	runErr := errors.Join(runErrs...)
	errMu.Unlock()

	return errors.Join(runErr, shutdownErr)
}

func (a *App) shutdown(ctx context.Context, stopped <-chan struct{}, drained bool) error {
	a.log.Info("App shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.shutdownTimeout)
	defer cancel()

	errs := make([]error, 0, len(a.components)+1)
	for _, c := range slices.Backward(a.components) {
		if err := c.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown %T: %w", c, err))
		}
	}

	if !drained {
		select {
		case <-stopped:
		default:
			select {
			case <-stopped:
			case <-shutdownCtx.Done():
				errs = append(errs, ErrShutdownTimeout)
			}
		}
	}

	if len(errs) == 0 {
		a.log.Info("App shutdown complete")
		return nil
	}

	joined := errors.Join(errs...)
	a.log.Error("App shutdown with errors", "errors", joined.Error())
	return joined
}
