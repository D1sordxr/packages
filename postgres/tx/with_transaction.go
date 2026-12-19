package tx

import (
	"context"
	"errors"
	"time"

	exec "github.com/D1sordxr/packages/postgres/executor"
)

const rollbackTimeout = 5 * time.Second

// WithTransaction runs fn in a transaction stored in ctx.
//
// If ctx already carries a transaction, fn joins it: commit and rollback are
// up to whoever started it. An error returned by fn or a panic rolls the
// transaction back.
func (m *ManagerImpl) WithTransaction(ctx context.Context, fn func(context.Context) error) error {
	_, err := m.GetTxExecutor(ctx)
	switch {
	case err == nil:
		return fn(ctx)
	case !errors.Is(err, exec.ErrTxNotFoundInContext):
		return err
	}

	tx, err := m.GetPoolExecutor().Begin(ctx)
	if err != nil {
		return err
	}

	committed := false
	// WithoutCancel: the rollback must reach the database even if ctx is cancelled,
	// bounded by rollbackTimeout so a dead connection cannot hang indefinitely.
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	ctxWithTx, err := m.InjectTxExecutor(ctx, tx)
	if err != nil {
		return err
	}

	if err = fn(ctxWithTx); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return err
	}
	committed = true

	return nil
}
