package cron

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// Worker starts handlers in order and stops them in reverse order.
// It implements app.Component.
type Worker struct {
	handlers []Handler

	mu      sync.Mutex
	started int
	stopped bool
	stop    chan struct{}
}

func NewWorker(hs ...Handler) *Worker {
	filtered := make([]Handler, 0, len(hs))
	for _, h := range hs {
		if h != nil {
			filtered = append(filtered, h)
		}
	}

	return &Worker{
		handlers: filtered,
		stop:     make(chan struct{}),
	}
}

func (w *Worker) Start(ctx context.Context) error {
	for idx, h := range w.handlers {
		ok, err := w.startHandler(ctx, idx, h)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
	}

	select {
	case <-ctx.Done():
	case <-w.stop:
	}

	return nil
}

func (w *Worker) startHandler(ctx context.Context, idx int, h Handler) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped || ctx.Err() != nil {
		return false, nil
	}

	if err := h.Start(ctx); err != nil {
		return false, fmt.Errorf("start handler %d (%T): %w", idx, h, err)
	}

	w.started = idx + 1
	return true, nil
}

func (w *Worker) Shutdown(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.stopped {
		w.stopped = true
		close(w.stop)
	}

	var errs []error
	for idx, h := range slices.Backward(w.handlers[:w.started]) {
		if err := h.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop handler %d (%T): %w", idx, h, err))
		}
	}
	w.started = 0

	return errors.Join(errs...)
}
