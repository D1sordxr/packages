// Package executor provides database access aware of a transaction stored in context.
package executor

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/D1sordxr/packages/ctxutil"
)

//go:generate ifacemaker -f *.go -s Impl -i Executor -p executor -o executor_interface.go

//go:generate gowrap gen -g -p . -i Executor -t ../../gowrap/errwrap.tmpl -o executor_with_errwrap.go -v "OpPrefix=postgres.Executor"

// Impl resolves a query executor from ctx: the transaction if one
// is stored in ctx, the pool otherwise.
type Impl struct {
	pool *pgxpool.Pool
}

func NewExecutor(pool *pgxpool.Pool) *Impl {
	return &Impl{
		pool: pool,
	}
}

func (e *Impl) Begin(ctx context.Context) (pgx.Tx, error) {
	if e.pool == nil {
		return nil, errors.New("pool is nil")
	}
	return e.pool.Begin(ctx)
}

func (e *Impl) GetExecutor(ctx context.Context) QueryExecutor {
	if tx, ok := ctxutil.Lookup[pgx.Tx](ctx); ok {
		return tx
	}
	return e.pool
}

func (e *Impl) GetPoolExecutor() *pgxpool.Pool {
	return e.pool
}

func (e *Impl) GetTxExecutor(ctx context.Context) (pgx.Tx, error) {
	tx, err := ctxutil.Value[pgx.Tx](ctx)
	if err != nil {
		if errors.Is(err, ctxutil.ErrNotFoundInContext) {
			return nil, ErrTxNotFoundInContext
		}
		return nil, err
	}
	return tx, nil
}

func (e *Impl) InjectTxExecutor(ctx context.Context, tx pgx.Tx) (context.Context, error) {
	if tx == nil {
		return ctx, errors.New("transaction is nil")
	}
	if _, ok := ctxutil.Lookup[pgx.Tx](ctx); ok {
		return ctx, fmt.Errorf("%T already exists in context", tx)
	}
	return ctxutil.WithValue[pgx.Tx](ctx, tx), nil
}

func (e *Impl) ExecBatch(ctx context.Context, batch *pgx.Batch) (err error) {
	if batch == nil || batch.Len() == 0 {
		return nil
	}

	br := e.GetExecutor(ctx).SendBatch(ctx, batch)
	defer func() {
		closeErr := br.Close()
		if err == nil {
			err = closeErr
		}
	}()

	for range batch.Len() {
		if _, err = br.Exec(); err != nil {
			return err
		}
	}

	return nil
}
