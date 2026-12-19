package executor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type stubBatchResults struct {
	pgx.BatchResults
	execErrs []error
	closeErr error
	execs    int
	closed   bool
}

func (s *stubBatchResults) Exec() (pgconn.CommandTag, error) {
	idx := s.execs
	s.execs++
	if idx < len(s.execErrs) {
		return pgconn.CommandTag{}, s.execErrs[idx]
	}
	return pgconn.CommandTag{}, nil
}

func (s *stubBatchResults) Close() error {
	s.closed = true
	return s.closeErr
}

type stubTx struct {
	pgx.Tx
	br *stubBatchResults
}

func (s *stubTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults {
	return s.br
}

func TestExecutorTxContextAndZeroAllocMiss(t *testing.T) {
	exec := NewExecutor(nil)

	if exec.GetPoolExecutor() != nil {
		t.Fatal("GetPoolExecutor() != nil")
	}

	if _, err := exec.GetTxExecutor(context.Background()); !errors.Is(err, ErrTxNotFoundInContext) {
		t.Fatalf("GetTxExecutor() = %v, want %v", err, ErrTxNotFoundInContext)
	}

	if _, err := exec.InjectTxExecutor(context.Background(), nil); err == nil {
		t.Fatal("InjectTxExecutor(nil) = nil, want error")
	}

	tx := &stubTx{}
	ctx, err := exec.InjectTxExecutor(context.Background(), tx)
	if err != nil {
		t.Fatalf("InjectTxExecutor() = %v", err)
	}

	if _, err = exec.InjectTxExecutor(ctx, tx); err == nil {
		t.Fatal("duplicate InjectTxExecutor() = nil, want error")
	}

	gotTx, err := exec.GetTxExecutor(ctx)
	if err != nil || gotTx != tx {
		t.Fatalf("GetTxExecutor() = %v, %v, want %v, nil", gotTx, err, tx)
	}

	if got := exec.GetExecutor(ctx); got != tx {
		t.Fatalf("GetExecutor(txCtx) = %v, want %v", got, tx)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = exec.GetExecutor(context.Background()) }); allocs != 0 {
		t.Fatalf("GetExecutor() miss allocates %v times, want 0", allocs)
	}
}

func TestExecBatch(t *testing.T) {
	t.Parallel()

	exec := NewExecutor(nil)

	t.Run("nil and empty batch are noops", func(t *testing.T) {
		t.Parallel()

		if err := exec.ExecBatch(context.Background(), nil); err != nil {
			t.Fatalf("ExecBatch(nil) = %v", err)
		}
		if err := exec.ExecBatch(context.Background(), &pgx.Batch{}); err != nil {
			t.Fatalf("ExecBatch(empty) = %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		br := &stubBatchResults{}
		ctx, err := exec.InjectTxExecutor(context.Background(), &stubTx{br: br})
		if err != nil {
			t.Fatal(err)
		}

		b := &pgx.Batch{}
		b.Queue("SELECT 1")
		b.Queue("SELECT 2")

		if err = exec.ExecBatch(ctx, b); err != nil {
			t.Fatalf("ExecBatch() = %v", err)
		}
		if br.execs != 2 || !br.closed {
			t.Fatalf("execs=%d closed=%v, want 2, true", br.execs, br.closed)
		}
	})

	t.Run("exec error still closes and returns exec error", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("query failed")
		br := &stubBatchResults{
			execErrs: []error{nil, boom},
			closeErr: errors.New("secondary close err"),
		}
		ctx, err := exec.InjectTxExecutor(context.Background(), &stubTx{br: br})
		if err != nil {
			t.Fatal(err)
		}

		b := &pgx.Batch{}
		b.Queue("SELECT 1")
		b.Queue("SELECT 2")
		b.Queue("SELECT 3")

		err = exec.ExecBatch(ctx, b)
		if !errors.Is(err, boom) {
			t.Fatalf("ExecBatch() = %v, want %v", err, boom)
		}
		if br.execs != 2 || !br.closed {
			t.Fatalf("execs=%d closed=%v, want 2, true", br.execs, br.closed)
		}
	})

	t.Run("close error is propagated", func(t *testing.T) {
		t.Parallel()

		closeBoom := errors.New("flush failed")
		br := &stubBatchResults{closeErr: closeBoom}
		ctx, err := exec.InjectTxExecutor(context.Background(), &stubTx{br: br})
		if err != nil {
			t.Fatal(err)
		}

		b := &pgx.Batch{}
		b.Queue("SELECT 1")

		if err = exec.ExecBatch(ctx, b); !errors.Is(err, closeBoom) {
			t.Fatalf("ExecBatch() = %v, want %v", err, closeBoom)
		}
	})
}

func TestExecutorWithErrWrap(t *testing.T) {
	t.Parallel()

	wrapped := NewExecutorWithErrWrap(NewExecutor(nil))

	if _, err := wrapped.Begin(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "postgres.Executor.Begin") {
		t.Fatalf("Begin(nil pool) = %v, want prefixed error", err)
	}

	_, err := wrapped.GetTxExecutor(context.Background())
	if !errors.Is(err, ErrTxNotFoundInContext) {
		t.Fatalf("GetTxExecutor() = %v, want wrapping %v", err, ErrTxNotFoundInContext)
	}
	if !strings.Contains(err.Error(), "postgres.Executor.GetTxExecutor") {
		t.Fatalf("error = %q, want operation prefix", err.Error())
	}

	if _, err = wrapped.InjectTxExecutor(context.Background(), nil); err == nil ||
		!strings.Contains(err.Error(), "postgres.Executor.InjectTxExecutor") {
		t.Fatalf("InjectTxExecutor(nil) = %v, want prefixed error", err)
	}

	boom := errors.New("batch failed")
	ctx, err := wrapped.InjectTxExecutor(context.Background(), &stubTx{br: &stubBatchResults{execErrs: []error{boom}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pgx.Batch{}
	b.Queue("SELECT 1")

	err = wrapped.ExecBatch(ctx, b)
	if !errors.Is(err, boom) || !strings.Contains(err.Error(), "postgres.Executor.ExecBatch") {
		t.Fatalf("ExecBatch() = %v, want prefixed %v", err, boom)
	}

	if wrapped.GetPoolExecutor() != nil {
		t.Fatal("GetPoolExecutor() != nil")
	}
	if wrapped.GetExecutor(ctx) == nil {
		t.Fatal("GetExecutor(txCtx) = nil")
	}
}
