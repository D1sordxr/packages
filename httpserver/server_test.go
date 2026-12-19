package httpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/D1sordxr/packages/app"
)

func waitAddr(t *testing.T, srv *Server) string {
	t.Helper()

	for range 200 {
		if addr := srv.Addr(); addr != nil {
			return "http://" + addr.String()
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatal("server did not start listening")
	return ""
}

func httpGet(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}

	return http.DefaultClient.Do(req)
}

func TestServerServesUntilShutdown(t *testing.T) {
	t.Parallel()

	inSlow := make(chan struct{})
	release := make(chan struct{})
	srv := New(Config{Addr: "127.0.0.1:0"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(inSlow)
			<-release
		}
		_, _ = io.WriteString(w, "ok")
	}))

	done := make(chan error, 1)
	go func() { done <- srv.Start(context.Background()) }()

	base := waitAddr(t, srv)

	resp, err := httpGet(context.Background(), base+"/")
	if err != nil {
		t.Fatalf("GET / = %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "ok" {
		t.Fatalf("body = %q, want ok", body)
	}

	// A request in flight during Shutdown is completed.
	slow := make(chan error, 1)
	go func() {
		resp, err := httpGet(context.Background(), base+"/slow")
		if err == nil {
			_ = resp.Body.Close()
		}
		slow <- err
	}()
	<-inSlow

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownDone <- srv.Shutdown(ctx)
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)

	if err = <-shutdownDone; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if err = <-slow; err != nil {
		t.Fatalf("in-flight request failed: %v", err)
	}
	if err = <-done; err != nil {
		t.Fatalf("Start() = %v, want nil", err)
	}
}

func TestStartFailsOnBusyAddress(t *testing.T) {
	t.Parallel()

	first := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())
	go func() { _ = first.Start(context.Background()) }()
	t.Cleanup(func() { _ = first.Shutdown(context.Background()) })

	_ = waitAddr(t, first)

	second := New(Config{Addr: first.Addr().String()}, http.NotFoundHandler())
	if err := second.Start(context.Background()); err == nil {
		t.Fatal("Start() on a busy address = nil, want error")
	}
}

func TestStartReturnsWhenContextCancelled(t *testing.T) {
	t.Parallel()

	srv := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()

	_ = waitAddr(t, srv)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start() did not return after ctx was cancelled")
	}
}

func TestStartWaitsForInFlightRequestOnContextCancel(t *testing.T) {
	t.Parallel()

	inSlow := make(chan struct{})
	release := make(chan struct{})
	srv := New(Config{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 5 * time.Second,
	}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(inSlow)
		<-release
		_, _ = io.WriteString(w, "done")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()

	base := waitAddr(t, srv)

	reqErr := make(chan error, 1)
	go func() {
		resp, err := httpGet(context.Background(), base+"/slow")
		if err == nil {
			_ = resp.Body.Close()
		}
		reqErr <- err
	}()
	<-inSlow

	cancel()

	select {
	case err := <-done:
		t.Fatalf("Start() returned early (%v) while request was still in flight", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)

	if err := <-reqErr; err != nil {
		t.Fatalf("in-flight request failed: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start() did not return after in-flight request completed")
	}
}

func TestStartForceClosesStuckRequestAfterShutdownTimeout(t *testing.T) {
	t.Parallel()

	inStuck := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	srv := New(Config{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 50 * time.Millisecond,
	}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(inStuck)
		<-release
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()

	base := waitAddr(t, srv)

	go func() {
		resp, err := httpGet(context.Background(), base+"/stuck")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-inStuck

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start() hung past ShutdownTimeout")
	}
}

func TestStartWithAlreadyCancelledContext(t *testing.T) {
	t.Parallel()

	srv := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())
	if srv.Addr() != nil {
		t.Fatalf("Addr() before Start = %v, want nil", srv.Addr())
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start(cancelled) = %v, want nil", err)
	}
}

func TestShutdownBeforeStart(t *testing.T) {
	t.Parallel()

	srv := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() before Start = %v, want nil", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start() after Shutdown = %v, want nil", err)
	}
}

type failingComponent struct{ err error }

func (f failingComponent) Start(context.Context) error {
	time.Sleep(50 * time.Millisecond)
	return f.err
}

func (failingComponent) Shutdown(context.Context) error { return nil }

func TestAppStopsWhenAnotherComponentFails(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	srv := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())
	a := app.New(slog.New(slog.DiscardHandler), srv, failingComponent{err: boom})

	done := make(chan error, 1)
	go func() { done <- a.Run(context.Background()) }()

	select {
	case err := <-done:
		if !errors.Is(err, boom) {
			t.Fatalf("Run() = %v, want error wrapping %v", err, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("app.Run() hangs after a component failed")
	}
}
