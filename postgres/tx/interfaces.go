package tx

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type executor interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	GetTxExecutor(ctx context.Context) (pgx.Tx, error)
	InjectTxExecutor(ctx context.Context, tx pgx.Tx) (context.Context, error)
}
