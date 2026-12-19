package tx

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	exec "github.com/D1sordxr/packages/postgres/executor"
)

type stubTx struct{ pgx.Tx }

type fakeExecutor struct {
	txErr error
	tx    pgx.Tx
}

func (f *fakeExecutor) GetPoolExecutor() *pgxpool.Pool { return nil }

func (f *fakeExecutor) GetTxExecutor(context.Context) (pgx.Tx, error) {
	if f.txErr != nil {
		return nil, f.txErr
	}
	return f.tx, nil
}

func (f *fakeExecutor) InjectTxExecutor(ctx context.Context, _ pgx.Tx) (context.Context, error) {
	return ctx, nil
}

func TestManagerUnitPaths(t *testing.T) {
	t.Parallel()

	t.Run("IsTx inside and outside tx", func(t *testing.T) {
		t.Parallel()

		m := NewManager(&fakeExecutor{txErr: exec.ErrTxNotFoundInContext})
		if err := m.IsTx(context.Background()); !errors.Is(err, exec.ErrTxNotFoundInContext) {
			t.Fatalf("IsTx() = %v, want %v", err, exec.ErrTxNotFoundInContext)
		}

		mInTx := NewManager(&fakeExecutor{tx: &stubTx{}})
		if err := mInTx.IsTx(context.Background()); err != nil {
			t.Fatalf("IsTx() inside tx = %v, want nil", err)
		}
	})

	t.Run("WithTransaction joins existing tx", func(t *testing.T) {
		t.Parallel()

		m := NewManager(&fakeExecutor{tx: &stubTx{}})

		called := false
		if err := m.WithTransaction(context.Background(), func(context.Context) error {
			called = true
			return nil
		}); err != nil {
			t.Fatalf("WithTransaction() = %v", err)
		}
		if !called {
			t.Fatal("fn was not called")
		}

		boom := errors.New("fn failed")
		if err := m.WithTransaction(context.Background(), func(context.Context) error {
			return boom
		}); !errors.Is(err, boom) {
			t.Fatalf("WithTransaction() = %v, want %v", err, boom)
		}
	})

	t.Run("WithTransaction propagates unexpected GetTxExecutor error", func(t *testing.T) {
		t.Parallel()

		wrongType := errors.New("wrong type")
		m := NewManager(&fakeExecutor{txErr: wrongType})

		err := m.WithTransaction(context.Background(), func(context.Context) error {
			t.Fatal("fn should not be called")
			return nil
		})
		if !errors.Is(err, wrongType) {
			t.Fatalf("WithTransaction() = %v, want %v", err, wrongType)
		}
	})

	t.Run("ManagerWithErrWrap prefixes errors", func(t *testing.T) {
		t.Parallel()

		wrapped := NewManagerWithErrWrap(NewManager(&fakeExecutor{txErr: exec.ErrTxNotFoundInContext}))
		err := wrapped.IsTx(context.Background())
		if !errors.Is(err, exec.ErrTxNotFoundInContext) || !strings.Contains(err.Error(), "postgres.tx.Manager.IsTx") {
			t.Fatalf("IsTx() = %v, want prefixed %v", err, exec.ErrTxNotFoundInContext)
		}

		boom := errors.New("boom")
		wrappedInTx := NewManagerWithErrWrap(NewManager(&fakeExecutor{tx: &stubTx{}}))
		err = wrappedInTx.WithTransaction(context.Background(), func(context.Context) error { return boom })
		if !errors.Is(err, boom) || !strings.Contains(err.Error(), "postgres.tx.Manager.WithTransaction") {
			t.Fatalf("WithTransaction() = %v, want prefixed %v", err, boom)
		}
	})
}
