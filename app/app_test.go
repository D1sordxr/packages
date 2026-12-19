package app

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"
)

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

type fakeComponent struct {
	name string

	startErr    error
	shutdownErr error
	blockStart  bool

	events *eventLog
}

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

func (f *fakeComponent) Start(ctx context.Context) error {
	f.events.add("start:" + f.name)
	if f.startErr != nil {
		return f.startErr
	}
	if f.blockStart {
		<-ctx.Done()
	}
	return nil
}

func (f *fakeComponent) Shutdown(context.Context) error {
	f.events.add("shutdown:" + f.name)
	return f.shutdownErr
}

type shutdownOnlyComponent struct {
	stop     chan struct{}
	stopOnce sync.Once
	events   *eventLog
	name     string
}

func (s *shutdownOnlyComponent) Start(context.Context) error {
	s.events.add("start:" + s.name)
	<-s.stop
	return nil
}

func (s *shutdownOnlyComponent) Shutdown(context.Context) error {
	s.events.add("shutdown:" + s.name)
	s.stopOnce.Do(func() { close(s.stop) })
	return nil
}

type hangingComponent struct {
	release chan struct{}
}

func (h *hangingComponent) Start(context.Context) error {
	<-h.release
	return nil
}

func (h *hangingComponent) Shutdown(context.Context) error {
	return nil
}

type ctxInspectComponent struct {
	gotValue any
	gotErr   error
	key      any
}

func (c *ctxInspectComponent) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (c *ctxInspectComponent) Shutdown(ctx context.Context) error {
	c.gotValue = ctx.Value(c.key)
	c.gotErr = ctx.Err()
	return nil
}

func TestAppShutsDownInReverseOrder(t *testing.T) {
	events := &eventLog{}
	a := &fakeComponent{name: "a", blockStart: true, events: events}
	b := &fakeComponent{name: "b", blockStart: true, events: events}
	c := &fakeComponent{name: "c", blockStart: true, events: events}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	if err := New(testLogger(), a, b, c).Run(ctx); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	got := events.snapshot()
	want := []string{"shutdown:c", "shutdown:b", "shutdown:a"}
	if len(got) < 3 {
		t.Fatalf("events = %v, want at least 3", got)
	}

	for i, w := range want {
		if got[len(got)-3+i] != w {
			t.Errorf("shutdown order = %v, want tail %v", got, want)
			break
		}
	}
}

func TestAppReturnsNilWhenComponentsStopCleanly(t *testing.T) {
	events := &eventLog{}
	comp := &fakeComponent{name: "quick", events: events}

	if err := New(testLogger(), comp).Run(context.Background()); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

func TestAppPropagatesStartError(t *testing.T) {
	events := &eventLog{}
	boom := errors.New("boom")
	comp := &fakeComponent{name: "bad", startErr: boom, events: events}

	err := New(testLogger(), comp).Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Run() = %v, want error wrapping %v", err, boom)
	}
}

func TestAppPropagatesShutdownError(t *testing.T) {
	events := &eventLog{}
	boom := errors.New("cannot close")
	comp := &fakeComponent{name: "leaky", blockStart: true, shutdownErr: boom, events: events}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := New(testLogger(), comp).Run(ctx)
	if !errors.Is(err, boom) {
		t.Fatalf("Run() = %v, want error wrapping %v", err, boom)
	}
}

func TestAppShutsDownEveryComponentEvenWhenOneFails(t *testing.T) {
	events := &eventLog{}
	first := &fakeComponent{name: "first", blockStart: true, events: events}
	broken := &fakeComponent{name: "broken", blockStart: true, shutdownErr: errors.New("nope"), events: events}
	last := &fakeComponent{name: "last", blockStart: true, events: events}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_ = New(testLogger(), first, broken, last).Run(ctx)

	got := events.snapshot()
	for _, want := range []string{"shutdown:first", "shutdown:broken", "shutdown:last"} {
		if !slices.Contains(got, want) {
			t.Errorf("missing %q in %v", want, got)
		}
	}
}

func TestWithShutdownTimeoutIgnoresNonPositive(t *testing.T) {
	app := New(testLogger()).With(WithShutdownTimeout(0), WithShutdownTimeout(-time.Second))
	if app.shutdownTimeout != defaultShutdownTimeout {
		t.Errorf("shutdownTimeout = %v, want %v", app.shutdownTimeout, defaultShutdownTimeout)
	}

	app = New(testLogger()).With(WithShutdownTimeout(time.Second))
	if app.shutdownTimeout != time.Second {
		t.Errorf("shutdownTimeout = %v, want 1s", app.shutdownTimeout)
	}
}

func TestAppShutsDownComponentThatIgnoresContextOnFailure(t *testing.T) {
	events := &eventLog{}
	boom := errors.New("boom")

	waitForShutdown := &shutdownOnlyComponent{name: "waiter", stop: make(chan struct{}), events: events}
	failing := &fakeComponent{name: "bad", startErr: boom, events: events}

	done := make(chan error, 1)
	go func() {
		done <- New(testLogger(), waitForShutdown, failing).
			With(WithShutdownTimeout(time.Second)).
			Run(context.Background())
	}()

	select {
	case err := <-done:
		if !errors.Is(err, boom) {
			t.Fatalf("Run() = %v, want error wrapping %v", err, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() deadlocked waiting for shutdown-only component")
	}

	got := events.snapshot()
	if !slices.Contains(got, "shutdown:waiter") {
		t.Fatalf("events = %v, want shutdown:waiter", got)
	}
}

func TestAppShutdownTimeoutOnContextCancel(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := New(testLogger(), &hangingComponent{release: release}).
		With(WithShutdownTimeout(30 * time.Millisecond)).
		Run(ctx)
	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("Run() = %v, want %v", err, ErrShutdownTimeout)
	}
}

func TestAppShutdownTimeoutPreservesStartError(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	boom := errors.New("boom")
	events := &eventLog{}

	err := New(testLogger(), &hangingComponent{release: release}, &fakeComponent{name: "bad", startErr: boom, events: events}).
		With(WithShutdownTimeout(30 * time.Millisecond)).
		Run(context.Background())
	if !errors.Is(err, boom) || !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("Run() = %v, want both %v and %v", err, boom, ErrShutdownTimeout)
	}
}

func TestAppHandlesNilLoggerComponentsAndOptions(t *testing.T) {
	events := &eventLog{}
	comp := &fakeComponent{name: "ok", events: events}
	comps := []Component{nil, comp, nil}

	a := New(nil, comps...).With(nil)
	comps[1] = nil // mutating caller slice must not affect App

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	got := events.snapshot()
	want := []string{"start:ok", "shutdown:ok"}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestAppPreservesContextValuesInShutdown(t *testing.T) {
	type ctxKey struct{}
	key := ctxKey{}

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key, "trace-1"))
	cancel()

	comp := &ctxInspectComponent{key: key}
	if err := New(testLogger(), comp).Run(ctx); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if comp.gotValue != "trace-1" {
		t.Fatalf("shutdown ctx value = %v, want trace-1", comp.gotValue)
	}
	if comp.gotErr != nil {
		t.Fatalf("shutdown ctx err = %v, want nil", comp.gotErr)
	}
}
