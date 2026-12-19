package tx

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	exec "github.com/D1sordxr/packages/postgres/executor"
)

type stubTx struct {
	pgx.Tx
	commitErr        error
	rollbackErr      error
	committed        bool
	rolledBack       bool
	rollbackCtxErr   error
	rollbackDeadline bool
}

func (s *stubTx) Commit(context.Context) error {
	s.committed = true
	return s.commitErr
}

func (s *stubTx) Rollback(ctx context.Context) error {
	s.rolledBack = true
	s.rollbackCtxErr = ctx.Err()
	_, s.rollbackDeadline = ctx.Deadline()
	return s.rollbackErr
}

type fakeExecutor struct {
	beginTx   pgx.Tx
	beginErr  error
	beginCnt  int
	tx        pgx.Tx
	txErr     error
	injectErr error
}

func (f *fakeExecutor) Begin(context.Context) (pgx.Tx, error) {
	f.beginCnt++
	if f.beginErr != nil {
		return nil, f.beginErr
	}
	return f.beginTx, nil
}

func (f *fakeExecutor) GetTxExecutor(context.Context) (pgx.Tx, error) {
	if f.txErr != nil {
		return nil, f.txErr
	}
	return f.tx, nil
}

func (f *fakeExecutor) InjectTxExecutor(ctx context.Context, _ pgx.Tx) (context.Context, error) {
	if f.injectErr != nil {
		return ctx, f.injectErr
	}
	return ctx, nil
}

func TestManagerIsTx(t *testing.T) {
	t.Parallel()

	m := NewManager(&fakeExecutor{txErr: exec.ErrTxNotFoundInContext})
	if err := m.IsTx(context.Background()); !errors.Is(err, exec.ErrTxNotFoundInContext) {
		t.Fatalf("IsTx() = %v, want %v", err, exec.ErrTxNotFoundInContext)
	}

	mInTx := NewManager(&fakeExecutor{tx: &stubTx{}})
	if err := mInTx.IsTx(context.Background()); err != nil {
		t.Fatalf("IsTx() inside tx = %v, want nil", err)
	}
}

func TestManagerWithTransactionCommit(t *testing.T) {
	t.Parallel()

	stx := &stubTx{}
	fe := &fakeExecutor{beginTx: stx, txErr: exec.ErrTxNotFoundInContext}
	m := NewManager(fe)

	if err := m.WithTransaction(context.Background(), func(context.Context) error {
		return nil
	}); err != nil {
		t.Fatalf("WithTransaction() = %v", err)
	}
	if fe.beginCnt != 1 || !stx.committed || stx.rolledBack {
		t.Fatalf("beginCnt=%d committed=%v rolledBack=%v", fe.beginCnt, stx.committed, stx.rolledBack)
	}
}

func TestManagerWithTransactionRollbackOnErrorWithCancelledCtx(t *testing.T) {
	t.Parallel()

	stx := &stubTx{}
	fe := &fakeExecutor{beginTx: stx, txErr: exec.ErrTxNotFoundInContext}
	m := NewManager(fe)

	ctx, cancel := context.WithCancel(context.Background())
	boom := errors.New("fn failed")

	err := m.WithTransaction(ctx, func(context.Context) error {
		cancel()
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTransaction() = %v, want %v", err, boom)
	}
	if stx.committed || !stx.rolledBack {
		t.Fatalf("committed=%v rolledBack=%v, want false, true", stx.committed, stx.rolledBack)
	}
	if stx.rollbackCtxErr != nil {
		t.Fatalf("rollback ctx was cancelled: %v", stx.rollbackCtxErr)
	}
	if !stx.rollbackDeadline {
		t.Fatal("rollback ctx had no deadline")
	}
}

func TestManagerWithTransactionRollbackOnPanic(t *testing.T) {
	t.Parallel()

	stx := &stubTx{}
	m := NewManager(&fakeExecutor{beginTx: stx, txErr: exec.ErrTxNotFoundInContext})

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = m.WithTransaction(context.Background(), func(context.Context) error {
			panic("kaboom")
		})
	}()

	if recovered != "kaboom" {
		t.Fatalf("recovered = %v, want kaboom", recovered)
	}
	if !stx.rolledBack || stx.committed {
		t.Fatalf("rolledBack=%v committed=%v, want true, false", stx.rolledBack, stx.committed)
	}
}

func TestManagerWithTransactionRollbackOnCommitError(t *testing.T) {
	t.Parallel()

	commitBoom := errors.New("commit failed")
	stx := &stubTx{commitErr: commitBoom}
	m := NewManager(&fakeExecutor{beginTx: stx, txErr: exec.ErrTxNotFoundInContext})

	if err := m.WithTransaction(context.Background(), func(context.Context) error {
		return nil
	}); !errors.Is(err, commitBoom) {
		t.Fatalf("WithTransaction() = %v, want %v", err, commitBoom)
	}
	if !stx.rolledBack {
		t.Fatal("expected rollback after commit failure")
	}
}

func TestManagerWithTransactionBeginAndInjectErrors(t *testing.T) {
	t.Parallel()

	beginBoom := errors.New("begin failed")
	mBeginErr := NewManager(&fakeExecutor{beginErr: beginBoom, txErr: exec.ErrTxNotFoundInContext})
	if err := mBeginErr.WithTransaction(context.Background(), func(context.Context) error {
		t.Fatal("fn should not run")
		return nil
	}); !errors.Is(err, beginBoom) {
		t.Fatalf("WithTransaction() = %v, want %v", err, beginBoom)
	}

	injectBoom := errors.New("inject failed")
	stx := &stubTx{}
	mInjectErr := NewManager(&fakeExecutor{beginTx: stx, injectErr: injectBoom, txErr: exec.ErrTxNotFoundInContext})
	if err := mInjectErr.WithTransaction(context.Background(), func(context.Context) error {
		t.Fatal("fn should not run")
		return nil
	}); !errors.Is(err, injectBoom) {
		t.Fatalf("WithTransaction() = %v, want %v", err, injectBoom)
	}
	if !stx.rolledBack {
		t.Fatal("expected rollback when InjectTxExecutor fails")
	}
}

func TestManagerWithTransactionJoinsExistingAndPropagatesErrors(t *testing.T) {
	t.Parallel()

	fe := &fakeExecutor{tx: &stubTx{}}
	m := NewManager(fe)

	called := false
	if err := m.WithTransaction(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil {
		t.Fatalf("WithTransaction() = %v", err)
	}
	if !called || fe.beginCnt != 0 {
		t.Fatalf("called=%v beginCnt=%d, want true, 0", called, fe.beginCnt)
	}

	boom := errors.New("fn failed")
	if err := m.WithTransaction(context.Background(), func(context.Context) error {
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("WithTransaction() = %v, want %v", err, boom)
	}

	wrongType := errors.New("wrong type")
	mWrong := NewManager(&fakeExecutor{txErr: wrongType})
	if err := mWrong.WithTransaction(context.Background(), func(context.Context) error {
		t.Fatal("fn should not be called")
		return nil
	}); !errors.Is(err, wrongType) {
		t.Fatalf("WithTransaction() = %v, want %v", err, wrongType)
	}
}

func TestManagerWithErrWrap(t *testing.T) {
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
}
