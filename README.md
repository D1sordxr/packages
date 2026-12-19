# packages

English · [Русский](README.ru.md)

> Reusable Go infrastructure library: concurrent component lifecycle with reverse-order graceful shutdown, PostgreSQL pool with context-bound transactions, confirming RabbitMQ publisher & consumer, Redis client, Kafka producer & consumer, HTTP server, cron worker, typed context helpers, and `slog`-based logging.

[![CI](https://img.shields.io/github/actions/workflow/status/D1sordxr/packages/ci.yml?branch=main&style=flat-square&logo=githubactions&logoColor=white&label=CI)](https://github.com/D1sordxr/packages/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go%201.27-00ADD8?style=flat-square&logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=flat-square&logo=redis&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-4c1?style=flat-square)

```bash
go get github.com/D1sordxr/packages@v1.0.0
```

Requires **Go 1.27**. Upgrading from an earlier version? See [Upgrading](#upgrading).

## Packages

| Package | Purpose |
|---|---|
| [app](app) | Runs `Component`s concurrently and stops them in reverse order within a shutdown timeout |
| [postgres](postgres) | `pgxpool` construction from `Config` and `PoolComponent` for periodic health checks and graceful close |
| [postgres/executor](postgres/executor) | Resolves the active `pgx.Tx` from context or falls back to the pool (`Querier`, `Executor`, `ExecBatch`) |
| [postgres/tx](postgres/tx) | Context-bound transaction manager (`WithTransaction`, nested join, panic rollback, bounded rollback timeout) |
| [rabbitmq](rabbitmq) | Context-aware `Dial` with retries, idempotent `Topology`, mandatory confirming `Publisher`, `Consumer` and `ConnectionComponent` |
| [redis](redis) | `go-redis` client construction from `Config` and `ClientComponent` for health checks and graceful close |
| [kafka](kafka) | `Producer` and `app.Component`-compatible `Consumer` over `segmentio/kafka-go` |
| [httpserver](httpserver) | `net/http` server as an `app.Component` with graceful drain on `Shutdown` or `Start` context cancel |
| [cron](cron) | `Worker` running a group of background handlers as one `app.Component` |
| [ctxutil](ctxutil) | Type-safe context values keyed by type (`WithValue`, zero-alloc `Lookup`, `Value`) |
| [log](log) | `*slog.Logger` builder, mutable request-scoped context fields (`Inject`/`Add`), and field-carrying errors (`Wrap`/`Err`) |
| [gowrap](gowrap) | `gowrap` template wrapping returned errors with operation names while preserving `errors.Is` / `errors.As` |

## Key decisions

- **One lifecycle contract.** Every long-running resource (`httpserver.Server`, `postgres.PoolComponent`, `redis.ClientComponent`, `rabbitmq.ConnectionComponent`, `rabbitmq.Consumer`, `kafka.Consumer`, `cron.Worker`) implements `app.Component`. `app.App` starts them concurrently, triggers shutdown immediately when any component fails or `ctx` cancels, and stops them in reverse registration order.
- **No global loggers.** Every package accepts a narrow `Logger` interface satisfied directly by `*slog.Logger`. `log` builds standard `*slog.Logger` instances with a `slog.Handler` middleware that injects context fields.
- **Transactions travel in `context.Context`.** Repositories depend on the narrow `executor.Querier`, while use cases depend on `tx.Manager`. Calling `WithTransaction` inside another joins the outer transaction; errors and panics trigger a rollback bounded to 5s via `context.WithoutCancel(ctx)`.
- **Zero-alloc hot paths.** `ctxutil.Lookup` does not allocate on cache/context misses, keeping `executor.GetExecutor` (outside a transaction) and `log.Fields` (without `Inject`) allocation-free.
- **Safe delivery defaults.** `rabbitmq.Publisher` publishes as `mandatory` in confirm mode and matches `basic.return` to `basic.ack` per message so unroutable messages return `ErrUnroutable`. `kafka.Consumer` uses `FetchMessage` + explicit `CommitMessages` only when the handler returns `nil` (with `GroupID` set), and both consumers recover handler panics and drain in-flight messages on shutdown.
- **Config structs carry `yaml` tags.** `postgres.Config`, `redis.Config`, `rabbitmq.Config`, `kafka.ProducerConfig`, `kafka.ConsumerConfig`, `httpserver.Config` and `log.Config` embed cleanly into service configs; connection URLs escape credentials and bracket IPv6 hosts.

## Usage

```go
import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/D1sordxr/packages/app"
	"github.com/D1sordxr/packages/httpserver"
	"github.com/D1sordxr/packages/postgres"
	exec "github.com/D1sordxr/packages/postgres/executor"
	"github.com/D1sordxr/packages/postgres/tx"
	"github.com/D1sordxr/packages/redis"
)

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log := slog.Default()

	pool, err := postgres.NewPool(ctx, &postgres.Config{
		Host: "localhost", Database: "app", User: "app", Password: "secret", SSLMode: "disable",
	})
	if err != nil {
		log.Error("init postgres", "error", err)
		return err
	}

	cache, err := redis.NewClient(ctx, &redis.Config{Addr: "localhost:6379"})
	if err != nil {
		pool.Close()
		log.Error("init redis", "error", err)
		return err
	}

	executor := exec.NewExecutor(pool)
	txManager := tx.NewManager(executor)
	// Repositories depend on exec.Querier (executor), use cases on tx.Manager.

	server := httpserver.New(httpserver.Config{Addr: ":8080"}, newRouter(executor, txManager, cache))

	// Components are stopped in reverse order: register connections first
	// so they are closed after everything that uses them.
	return app.New(log,
		postgres.NewPoolComponent(pool, log, 0),
		redis.NewClientComponent(cache, log, 0),
		server,
	).With(app.WithShutdownTimeout(10 * time.Second)).Run(ctx)
}
```

### Components

```go
type Component interface {
	Start(ctx context.Context) error    // blocks until ctx is cancelled or Shutdown is called
	Shutdown(ctx context.Context) error // releases resources within ctx deadline
}
```

`App` stops when `ctx` is cancelled, when any component returns an error, or when all components exit on their own.

### Transactions

```go
type Repo struct{ q exec.Querier }

func (r *Repo) Create(ctx context.Context, v int) error {
	_, err := r.q.GetExecutor(ctx).Exec(ctx, `INSERT INTO t (v) VALUES ($1)`, v)
	return err
}
```

```go
err := txManager.WithTransaction(ctx, func(ctx context.Context) error {
	if err := repo.Create(ctx, 1); err != nil {
		return err // rolls back
	}
	return other.Do(ctx) // nested WithTransaction calls join this transaction
})
```

### RabbitMQ

```go
conn, err := rabbitmq.Dial(ctx, &rabbitmq.Config{Host: "localhost", Port: 5672, Username: "guest", Password: "guest"})

// Delayed delivery: messages wait in "delay" and are dead-lettered into "main".
err = rabbitmq.Topology{
	Exchanges: []rabbitmq.Exchange{
		{Name: "main", Kind: amqp.ExchangeDirect, Durable: true},
		{Name: "delay", Kind: amqp.ExchangeDirect, Durable: true},
	},
	Queues: []rabbitmq.Queue{
		{Name: "main", Durable: true},
		{Name: "delay", Durable: true, Args: rabbitmq.DelayQueueArgs("main", "", 0)},
	},
	Bindings: []rabbitmq.Binding{
		{Queue: "main", Exchange: "main"},
		{Queue: "delay", Exchange: "delay"},
	},
}.Declare(conn)

publisher, err := rabbitmq.NewPublisher(conn)
err = publisher.Publish(ctx, "delay", "", amqp.Publishing{Body: body, Expiration: rabbitmq.Expiration(time.Minute)})
if errors.Is(err, rabbitmq.ErrUnroutable) {
	// no queue is bound for this exchange and routing key: the message was not stored
}

consumer := rabbitmq.NewConsumer(conn, rabbitmq.ConsumerConfig{Queue: "main", Prefetch: 10},
	func(ctx context.Context, d amqp.Delivery) error {
		return handle(ctx, d.Body) // nil acks; an error or a panic rejects without requeue
	}, log)

a := app.New(log,
	rabbitmq.NewConnectionComponent(conn), // fails the app if the broker drops the connection
	consumer,                              // finishes in-flight deliveries on shutdown
)
```

### Kafka

```go
producer, err := kafka.NewProducer(kafka.ProducerConfig{Brokers: []string{"localhost:9092"}})
defer producer.Close()

err = producer.Publish(ctx, "events", []byte("key"), []byte("payload"))

consumer, err := kafka.NewConsumer(
	kafka.ConsumerConfig{Brokers: []string{"localhost:9092"}, Topic: "events", GroupID: "workers"},
	func(ctx context.Context, msg kgo.Message) error {
		return handle(ctx, msg.Value) // nil commits offset; an error or panic skips commit
	},
	log,
)

a := app.New(log, consumer)
```

### HTTP server

`httpserver.Server` listens on `Config.Addr` and serves until `Shutdown` is called or the context passed to `Start` is cancelled. Both stop accepting connections and wait for active requests: `Shutdown` within its `ctx` deadline, a cancelled `Start` within `Config.ShutdownTimeout` (10s by default). `ReadHeaderTimeout` defaults to 5s; other timeouts are off unless set. `Addr()` returns the bound address, handy with `":0"` in tests.

### Logging

`log.New` builds a `*slog.Logger` (JSON or text) whose handler appends context fields to every record logged with a `*Context` method. `Inject` starts a mutable field set; `Add` extends it further down the call chain, and the caller of `Inject` sees those additions too:

```go
logger, err := log.New(log.Config{Level: "debug", Format: log.FormatText}, os.Stdout)

ctx = log.Inject(ctx, "request_id", requestID)
log.Add(ctx, "user_id", userID)
logger.InfoContext(ctx, "request handled")
```

`log.Wrap` attaches fields to an error (returning `nil` when `err` is `nil`), and `log.Err(err)` renders the full message together with those fields as one `error` group. `log.Discard()` returns a discard logger for tests.

### Error-wrapping decorators

`executor` and `tx` ship `*WithErrWrap` decorators generated from [gowrap/errwrap.tmpl](gowrap/errwrap.tmpl). They prefix returned errors with the operation name and preserve `errors.Is` / `errors.As`:

```go
executor := exec.NewExecutorWithErrWrap(exec.NewExecutor(pool))
txManager := tx.NewManagerWithErrWrap(tx.NewManager(executor))
```

Using the template in another module:

```go
//go:generate gowrap gen -g -p . -i UseCase -t $GOWRAP_TPL -o usecase_with_errwrap.go -v "OpPrefix=orders.UseCase"
```

```bash
GOWRAP_TPL=$(go list -m -f '{{.Dir}}' github.com/D1sordxr/packages)/gowrap/errwrap.tmpl go generate ./...
```

## Upgrading

### From v0.4 to v1.0

`v1.0.0` stabilizes the public API across all packages and unifies `kafka` with the rest of the module. Services using `app`, `cron`, `ctxutil`, `httpserver`, `log`, `postgres`, `postgres/executor` (via `NewExecutor` / `Querier`), `postgres/tx` (via `NewManager` / `Manager`), `rabbitmq` and `redis` upgrade without code changes unless they reference the renamed concrete types below.

- **`kafka/consumer` and `kafka/producer` are unified into `kafka`.** `NewProducer` and `NewConsumer` return errors instead of panicking, `Consumer` implements `app.Component`, `kafka.Logger` matches `*slog.Logger`, handler panics are recovered, and offsets are committed only when `Handler` returns `nil` (when `GroupID` is set). `IProducer` is removed.
- **`postgres/executor`:** `ExecutorImpl` is renamed to `Impl`, and `Begin(ctx) (pgx.Tx, error)` is added to `Executor`. `NewExecutor(pool)` and `Querier` are unchanged.
- **`postgres/tx`:** `ManagerImpl` is renamed to `Impl`; `WithTransaction` delegates `Begin` through `executor` and bounds rollbacks to 5s. `NewManager(executor)` and `Manager` are unchanged.
- **`ctxutil.Value`:** error prefix shortened from `pkg.ctxutil.Value` to `ctxutil.Value`.
- **`log.Wrap`:** returns `nil` when `err` is `nil`, and omits the `": "` prefix when `msg` is empty.
- Dependencies updated to `pgx/v5` v5.13.0, `amqp091-go` v1.17.0 and `go-redis/v9` v9.24.1.

<details>
<summary>From v0.3 to v0.4</summary>

`v0.4.0` replaced the zap-based `log` package with `log/slog`:

- Removed `log.Default`, `log.Log`, `log.Logger`, `AsyncLogger`, `LogPanic`, `LogGRPC`, zap and `go-grpc-middleware`. Build `*slog.Logger` with `log.New(cfg, w)` and pass it explicitly.
- `log.Config` keeps `Level`, `Format` and `AddSource`; invalid values return an error from `New`.
- Context fields are stored with `log.Inject` / `log.Add` instead of string keys (`_request_id`, `_debug`); importing `log` no longer subscribes to `SIGHUP`.
- `FieldsError` gained `Unwrap` and dropped `Origin`; `Wrap` no longer mutates the wrapped error's fields.
- Added zero-alloc `ctxutil.Lookup`.

</details>

<details>
<summary>From v0.2 to v0.3</summary>

`v0.3.0` rewrote the PostgreSQL layer, raised Go to 1.27, and added `app`, `cron`, `ctxutil`, `httpserver`, `postgres/tx`, `rabbitmq`, `redis` and `gowrap`:

- Removed `postgres/uow` in favor of `tx.Manager.WithTransaction(ctx, fn)`.
- Rewrote `postgres/executor`: `NewManager` → `NewExecutor`, `InjectTx`/`ExtractTx` → `InjectTxExecutor`/`GetTxExecutor`, batch executors → `ExecBatch(ctx, *pgx.Batch)`.
- `postgres.NewPool(ctx, cfg)` returns `*pgxpool.Pool` and verifies connectivity with a ping; `postgres.Pool`, `postgres.Connection` and `Migration` were removed; `ConnectionString()` returns an escaped `postgres://` URL.

</details>

## Development

```bash
go test -race -shuffle=on ./...
golangci-lint run ./...
```

Integration tests for `postgres`, `postgres/tx`, `rabbitmq` and `redis` run when the corresponding environment variables are set:

```bash
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:16-alpine
docker run -d --rm --name rabbit -p 55672:5672 rabbitmq:3-alpine
docker run -d --rm --name redis -p 56379:6379 redis:7-alpine

PACKAGES_TEST_POSTGRES_DSN='postgres://postgres:test@localhost:55432/postgres?sslmode=disable' \
PACKAGES_TEST_RABBITMQ_URL='amqp://guest:guest@localhost:55672/' \
PACKAGES_TEST_REDIS_ADDR='localhost:56379' \
	go test -race -shuffle=on ./...
```

Code generation requires [`ifacemaker`](https://github.com/vburenin/ifacemaker) and [`gowrap`](https://github.com/hexdigest/gowrap) in `PATH`:

```bash
go generate ./...
```

## CI

[ci.yml](.github/workflows/ci.yml) runs on pushes to `main` and pull requests (Go 1.27):

- **Build & Test** — verifies `go mod tidy` has no diff, runs `go build ./...`, `go vet ./...`, and `go test -race -shuffle=on -covermode=atomic ./...`, and uploads the coverage artifact.
- **Lint** — checks `gofmt -l .` and runs `golangci-lint v2.16.0` with [.golangci.yml](.golangci.yml).
- **Integration** — spins up `postgres:16-alpine`, `rabbitmq:3-alpine` and `redis:7-alpine` service containers and runs `go test -race -shuffle=on -v ./postgres ./postgres/tx ./rabbitmq ./redis`.

## Repository layout

```text
.github/workflows/     # ci.yml (build/test, lint, integration services)
app/                   # App runner, Component and Logger interfaces
cron/                  # Worker (app.Component) and Handler interface
ctxutil/               # Type-keyed context helpers (WithValue, Lookup, Value)
gowrap/                # errwrap.tmpl error-wrapping decorator template
httpserver/            # net/http Server as an app.Component
kafka/                 # Producer and app.Component Consumer (kafka-go)
log/                   # slog logger builder, context handler, FieldsError
postgres/              # Config, NewPool, PoolComponent
  executor/            # Querier, Executor, ExecBatch, errwrap decorator
  tx/                  # Context-bound Manager, WithTransaction, errwrap decorator
rabbitmq/              # Dial, Topology, confirming Publisher, Consumer, ConnectionComponent
redis/                 # Config, NewClient, ClientComponent
.golangci.yml          # golangci-lint v2 configuration
```

## Tech

Go 1.27 · log/slog · pgx v5 · amqp091-go · go-redis v9 · segmentio/kafka-go · gowrap · ifacemaker · golangci-lint v2

## License

MIT, see [LICENSE](LICENSE).
