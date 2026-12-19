package cron

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (e *eventLog) add(s string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, s)
}

func (e *eventLog) snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.events)
}

type fakeHandler struct {
	name     string
	startErr error
	stopErr  error
	onStart  func()
	events   *eventLog
}

func (h *fakeHandler) Start(context.Context) error {
	h.events.add("start:" + h.name)
	if h.onStart != nil {
		h.onStart()
	}
	return h.startErr
}

func (h *fakeHandler) Stop(context.Context) error {
	h.events.add("stop:" + h.name)
	return h.stopErr
}

func TestWorkerStopsInReverseOrder(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	boom := errors.New("boom")
	started := make(chan struct{})
	w := NewWorker(
		&fakeHandler{name: "a", events: events},
		&fakeHandler{name: "b", stopErr: boom, onStart: func() { close(started) }, events: events},
	)

	done := make(chan error, 1)
	go func() { done <- w.Start(context.Background()) }()

	<-started
	if err := w.Shutdown(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Shutdown() = %v, want error wrapping %v", err, boom)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start() did not return after Shutdown")
	}

	want := []string{"start:a", "start:b", "stop:b", "stop:a"}
	if got := events.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestWorkerPartialStartOnlyStopsStartedHandlers(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	boom := errors.New("start failed")
	w := NewWorker(
		&fakeHandler{name: "a", events: events},
		&fakeHandler{name: "b", startErr: boom, events: events},
		&fakeHandler{name: "c", events: events},
	)

	if err := w.Start(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Start() = %v, want error wrapping %v", err, boom)
	}

	if err := w.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}

	want := []string{"start:a", "start:b", "stop:a"}
	if got := events.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestWorkerShutdownBeforeStart(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	w := NewWorker(&fakeHandler{name: "a", events: events})

	if err := w.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	if err := w.Start(context.Background()); err != nil {
		t.Fatalf("Start() = %v, want nil", err)
	}

	if got := events.snapshot(); len(got) != 0 {
		t.Fatalf("events = %v, want empty", got)
	}
}

func TestWorkerShutdownIsIdempotent(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	started := make(chan struct{})
	w := NewWorker(&fakeHandler{name: "a", onStart: func() { close(started) }, events: events})

	done := make(chan error, 1)
	go func() { done <- w.Start(context.Background()) }()

	<-started
	if err := w.Shutdown(context.Background()); err != nil {
		t.Fatalf("first Shutdown() = %v", err)
	}
	if err := w.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown() = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}

	want := []string{"start:a", "stop:a"}
	if got := events.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestWorkerStopsOnContextCancel(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	started := make(chan struct{})
	w := NewWorker(nil, &fakeHandler{name: "a", onStart: func() { close(started) }, events: events}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()

	<-started
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start() did not return after ctx cancel")
	}
}
