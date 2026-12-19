package log

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func decode(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()

	var records []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}

		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		records = append(records, record)
	}

	return records
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	for name, cfg := range map[string]Config{
		"level":  {Level: "verbose"},
		"format": {Format: "xml"},
	} {
		if _, err := New(cfg, &bytes.Buffer{}); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestNewFiltersByLevel(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{Level: "WARN"}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	logger.Info("dropped")
	logger.Warn("kept")

	records := decode(t, &buf)
	if len(records) != 1 || records[0]["msg"] != "kept" {
		t.Fatalf("records = %v", records)
	}
}

func TestNewTextFormat(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{Format: FormatText}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	logger.InfoContext(Inject(context.Background(), "request_id", "r1"), "hello")

	if got := buf.String(); !strings.Contains(got, "msg=hello") || !strings.Contains(got, "request_id=r1") {
		t.Fatalf("output = %q", got)
	}
}

func TestContextFieldsReachRecords(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	ctx := Inject(context.Background(), "request_id", "r1")
	Add(ctx, "user_id", "u1")

	logger.With("component", "grpc").InfoContext(ctx, "handled")
	logger.Info("no context")

	records := decode(t, &buf)
	if len(records) != 2 {
		t.Fatalf("records = %v", records)
	}

	first := records[0]
	if first["request_id"] != "r1" || first["user_id"] != "u1" || first["component"] != "grpc" {
		t.Fatalf("first record = %v", first)
	}

	if _, ok := records[1]["request_id"]; ok {
		t.Fatalf("second record has context fields: %v", records[1])
	}
}

func TestAddIsVisibleToTheInjectingCaller(t *testing.T) {
	t.Parallel()

	ctx := Inject(context.Background(), "request_id", "r1")

	inner, cancel := context.WithCancel(ctx)
	defer cancel()

	Add(inner, "user_id", "u1")

	got := fmt.Sprint(Fields(ctx))
	if got != "[request_id r1 user_id u1]" {
		t.Fatalf("fields = %s", got)
	}
}

func TestInjectInheritsWithoutSharing(t *testing.T) {
	t.Parallel()

	parent := Inject(context.Background(), "request_id", "r1")
	child := Inject(parent, "span", "s1")

	Add(child, "user_id", "u1")

	if got := fmt.Sprint(Fields(parent)); got != "[request_id r1]" {
		t.Fatalf("parent fields = %s", got)
	}

	if got := fmt.Sprint(Fields(child)); got != "[request_id r1 span s1 user_id u1]" {
		t.Fatalf("child fields = %s", got)
	}
}

func TestAddWithoutInjectIsNoop(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	Add(ctx, "user_id", "u1")

	if fields := Fields(ctx); fields != nil {
		t.Fatalf("fields = %v", fields)
	}
}

func TestAddIsSafeForConcurrentUse(t *testing.T) {
	t.Parallel()

	ctx := Inject(context.Background())
	logger := slog.New(NewContextHandler(slog.DiscardHandler))

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			Add(ctx, "n", i)
			logger.InfoContext(ctx, "tick")
		})
	}
	wg.Wait()

	if got := len(Fields(ctx)); got != 100 {
		t.Fatalf("len(fields) = %d", got)
	}
}

var errNotFound = errors.New("not found")

func TestWrapMergesFieldsAndKeepsChain(t *testing.T) {
	t.Parallel()

	inner := Wrap("load user", errNotFound, Fld{"user_id": "u1", "attempt": 1})
	outer := Wrap("handle request", inner, Fld{"attempt": 2})

	if !errors.Is(outer, errNotFound) {
		t.Fatal("errors.Is lost the original error")
	}

	if got := outer.Error(); got != "handle request: load user: not found" {
		t.Fatalf("message = %q", got)
	}

	var fieldsErr *FieldsError
	if !errors.As(outer, &fieldsErr) {
		t.Fatal("errors.As found no FieldsError")
	}

	fields := fieldsErr.Fields()
	if fields["user_id"] != "u1" || fields["attempt"] != 2 {
		t.Fatalf("fields = %v", fields)
	}

	innerFields, ok := errors.AsType[*FieldsError](inner)
	if !ok || innerFields.fields["attempt"] != 1 {
		t.Fatal("Wrap modified the fields of the inner error")
	}
}

func TestErrAttribute(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	wrapped := fmt.Errorf("outer: %w", Wrap("load user", errNotFound, Fld{"user_id": "u1"}))

	logger.Error("plain", Err(errNotFound))
	logger.Error("with fields", Err(wrapped))
	logger.Error("nil", Err(nil))

	records := decode(t, &buf)
	if len(records) != 3 {
		t.Fatalf("records = %v", records)
	}

	if records[0][ErrorKey] != "not found" {
		t.Fatalf("plain = %v", records[0])
	}

	group, ok := records[1][ErrorKey].(map[string]any)
	if !ok || group["msg"] != "outer: load user: not found" || group["user_id"] != "u1" {
		t.Fatalf("with fields = %v", records[1])
	}

	if _, ok := records[2][ErrorKey]; ok {
		t.Fatalf("nil = %v", records[2])
	}
}

func TestFieldsWithoutInjectDoesNotAllocate(t *testing.T) {
	ctx := context.Background()

	if allocs := testing.AllocsPerRun(100, func() { _ = Fields(ctx) }); allocs != 0 {
		t.Fatalf("Fields() without Inject allocates %v times, want 0", allocs)
	}
}

func TestNewRejectsNilWriter(t *testing.T) {
	t.Parallel()

	if _, err := New(Config{}, nil); err == nil {
		t.Fatal("New(cfg, nil) = nil, want error")
	}
}

func TestNewAddSourceAndDiscard(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{AddSource: true}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	logger.Info("with source")
	records := decode(t, &buf)
	if len(records) != 1 || records[0]["source"] == nil {
		t.Fatalf("records = %v, want source field", records)
	}

	Discard().Error("dropped")
}

func TestWrapEdgeCasesAndFieldsErrorSafety(t *testing.T) {
	t.Parallel()

	if err := Wrap("op", nil, Fld{"k": "v"}); err != nil {
		t.Fatalf("Wrap(nil) = %v, want nil", err)
	}

	err := Wrap("", errNotFound, Fld{"id": 1})
	if err.Error() != "not found" {
		t.Fatalf("Wrap empty msg = %q, want %q", err.Error(), "not found")
	}
	if !errors.Is(err, errNotFound) {
		t.Fatal("errors.Is lost original error")
	}

	var nilFE *FieldsError
	if nilFE.Error() != "" || nilFE.Unwrap() != nil || nilFE.Fields() != nil || nilFE.LogValue().Kind() != slog.KindAny {
		t.Fatalf("nil *FieldsError methods misbehaved")
	}

	zeroFE := &FieldsError{}
	if zeroFE.Error() != "" {
		t.Fatalf("zero FieldsError.Error() = %q, want empty", zeroFE.Error())
	}

	var buf bytes.Buffer
	logger, buildErr := New(Config{}, &buf)
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	fe, _ := errors.AsType[*FieldsError](err)
	logger.Error("direct", slog.Any("err", fe))
	records := decode(t, &buf)
	group, ok := records[0]["err"].(map[string]any)
	if !ok || group["msg"] != "not found" || group["id"] != float64(1) {
		t.Fatalf("direct LogValue record = %v", records[0])
	}
}

func TestContextHandlerWithGroupAndNilSafety(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger, err := New(Config{}, &buf)
	if err != nil {
		t.Fatal(err)
	}

	ctx := Inject(context.Background(), "request_id", "r1")
	Add(ctx) // empty add is a no-op
	logger.WithGroup("req").InfoContext(ctx, "grouped")

	records := decode(t, &buf)
	group, ok := records[0]["req"].(map[string]any)
	if !ok || group["request_id"] != "r1" {
		t.Fatalf("grouped record = %v", records[0])
	}

	var nilCtx context.Context
	Add(nilCtx, "k", "v")
	if got := Fields(nilCtx); got != nil {
		t.Fatalf("Fields(nil) = %v, want nil", got)
	}
	if err := NewContextHandler(nil).Handle(nilCtx, slog.Record{}); err != nil {
		t.Fatalf("Handle(nil) = %v, want nil", err)
	}
}
