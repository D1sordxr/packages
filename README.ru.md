# packages

[English](README.md) · Русский

> Переиспользуемая инфраструктурная библиотека на Go: конкурентный жизненный цикл компонентов с graceful shutdown в обратном порядке, пул PostgreSQL с транзакциями в контексте, подтверждающий publisher и consumer для RabbitMQ, клиент Redis, producer и consumer для Kafka, HTTP-сервер, cron-воркер, типобезопасный контекст и логирование на `slog`.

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

Требуется **Go 1.27**. Обновляетесь с предыдущей версии? См. [Обновление](#обновление).

## Пакеты

| Пакет | Назначение |
|---|---|
| [app](app) | Запускает `Component` конкурентно и останавливает их в обратном порядке в пределах таймаута |
| [postgres](postgres) | Создание `pgxpool` из `Config` и `PoolComponent` для периодических health-check'ов и graceful close |
| [postgres/executor](postgres/executor) | Берёт активную `pgx.Tx` из контекста или падает на пул (`Querier`, `Executor`, `ExecBatch`) |
| [postgres/tx](postgres/tx) | Менеджер транзакций в контексте (`WithTransaction`, вложенные вызовы, откат при панике, ограниченный таймаут rollback) |
| [rabbitmq](rabbitmq) | `Dial` с поддержкой `ctx` и ретраями, идемпотентная `Topology`, mandatory `Publisher` с confirm-режимом, `Consumer` и `ConnectionComponent` |
| [redis](redis) | Создание клиента `go-redis` из `Config` и `ClientComponent` для health-check'ов и graceful close |
| [kafka](kafka) | `Producer` и `Consumer` (`app.Component`) поверх `segmentio/kafka-go` |
| [httpserver](httpserver) | `net/http`-сервер как `app.Component` с graceful drain по `Shutdown` или отмене `ctx` в `Start` |
| [cron](cron) | `Worker`, запускающий группу фоновых обработчиков как один `app.Component` |
| [ctxutil](ctxutil) | Типобезопасные значения в контексте с ключом по типу (`WithValue`, zero-alloc `Lookup`, `Value`) |
| [log](log) | Конструктор `*slog.Logger`, request-scoped поля в контексте (`Inject`/`Add`) и ошибки с полями (`Wrap`/`Err`) |
| [gowrap](gowrap) | Шаблон `gowrap`, добавляющий имя операции к возвращаемым ошибкам с сохранением `errors.Is` / `errors.As` |

## Ключевые решения

- **Единый контракт жизненного цикла.** Каждый долгоживущий ресурс (`httpserver.Server`, `postgres.PoolComponent`, `redis.ClientComponent`, `rabbitmq.ConnectionComponent`, `rabbitmq.Consumer`, `kafka.Consumer`, `cron.Worker`) реализует `app.Component`. `app.App` запускает их конкурентно, сразу инициирует остановку при падении любого компонента или отмене `ctx` и останавливает всё в порядке, обратном регистрации.
- **Без глобальных логгеров.** Каждый пакет принимает узкий интерфейс `Logger`, которому напрямую удовлетворяет `*slog.Logger`. Пакет `log` собирает стандартный `*slog.Logger` с middleware-хендлером для полей из контекста.
- **Транзакция передаётся в `context.Context`.** Репозитории зависят от узкого `executor.Querier`, use case'ы — от `tx.Manager`. Вложенный `WithTransaction` присоединяется к внешней транзакции; ошибка или паника запускают rollback через `context.WithoutCancel(ctx)` с таймаутом 5s.
- **Горячие пути без аллокаций.** `ctxutil.Lookup` не аллоцирует при отсутствии значения в контексте, благодаря чему `executor.GetExecutor` (вне транзакции) и `log.Fields` (без `Inject`) работают с нулём аллокаций.
- **Надёжная доставка по умолчанию.** `rabbitmq.Publisher` публикует с флагом `mandatory` в confirm-режиме и сопоставляет `basic.return` с `basic.ack` по каждому сообщению, возвращая `ErrUnroutable` при отсутствии маршрута. `kafka.Consumer` использует `FetchMessage` + явный `CommitMessages` только при `nil` от хендлера (когда задан `GroupID`), а оба консьюмера перехватывают паники и дожидаются обработки текущих сообщений на shutdown.
- **Конфиги готовы к YAML.** `postgres.Config`, `redis.Config`, `rabbitmq.Config`, `kafka.ProducerConfig`, `kafka.ConsumerConfig`, `httpserver.Config` и `log.Config` размечены `yaml`-тегами; генерация URL корректно экранирует креды и обрамляет IPv6-хосты.

## Использование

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
	// Репозитории зависят от exec.Querier (executor), use case'ы — от tx.Manager.

	server := httpserver.New(httpserver.Config{Addr: ":8080"}, newRouter(executor, txManager, cache))

	// Компоненты останавливаются в обратном порядке: регистрируйте подключения первыми,
	// чтобы они закрывались после всех компонентов, которые их используют.
	return app.New(log,
		postgres.NewPoolComponent(pool, log, 0),
		redis.NewClientComponent(cache, log, 0),
		server,
	).With(app.WithShutdownTimeout(10 * time.Second)).Run(ctx)
}
```

### Компоненты

```go
type Component interface {
	Start(ctx context.Context) error    // блокируется до отмены ctx или вызова Shutdown
	Shutdown(ctx context.Context) error // освобождает ресурсы в пределах дедлайна ctx
}
```

`App` завершает работу при отмене `ctx`, при возврате ошибки любым компонентом или когда все компоненты завершились сами.

### Транзакции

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
		return err // откат транзакции
	}
	return other.Do(ctx) // вложенные вызовы WithTransaction присоединяются к этой транзакции
})
```

### RabbitMQ

```go
conn, err := rabbitmq.Dial(ctx, &rabbitmq.Config{Host: "localhost", Port: 5672, Username: "guest", Password: "guest"})

// Отложенная доставка: сообщения ждут в "delay" и через dead-letter попадают в "main".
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
	// нет привязанной очереди для данного exchange и routing key: сообщение не сохранено
}

consumer := rabbitmq.NewConsumer(conn, rabbitmq.ConsumerConfig{Queue: "main", Prefetch: 10},
	func(ctx context.Context, d amqp.Delivery) error {
		return handle(ctx, d.Body) // nil -> ack; ошибка или паника -> reject без requeue
	}, log)

a := app.New(log,
	rabbitmq.NewConnectionComponent(conn), // завершает приложение при обрыве соединения с брокером
	consumer,                              // дожидается обработки текущих сообщений при остановке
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
		return handle(ctx, msg.Value) // nil -> commit offset; ошибка или паника -> без commit
	},
	log,
)

a := app.New(log, consumer)
```

### HTTP-сервер

`httpserver.Server` слушает `Config.Addr` и обслуживает запросы до вызова `Shutdown` или отмены контекста, переданного в `Start`. В обоих случаях сервер перестаёт принимать новые соединения и дожидается активных запросов: при `Shutdown` — в пределах дедлайна `ctx`, при отмене `Start` — в пределах `Config.ShutdownTimeout` (по умолчанию 10s). `ReadHeaderTimeout` по умолчанию равен 5s; остальные таймауты выключены, пока не заданы. `Addr()` возвращает фактический адрес прослушивания, что удобно с `":0"` в тестах.

### Логирование

`log.New` собирает `*slog.Logger` (JSON или text), чей handler добавляет поля из контекста в каждую запись, залогированную через `*Context`-методы. `Inject` создаёт изменяемый набор полей; `Add` дополняет его глубже по стеку вызовов, и вызывающая сторона тоже видит добавленные поля:

```go
logger, err := log.New(log.Config{Level: "debug", Format: log.FormatText}, os.Stdout)

ctx = log.Inject(ctx, "request_id", requestID)
log.Add(ctx, "user_id", userID)
logger.InfoContext(ctx, "request handled")
```

`log.Wrap` прикрепляет поля к ошибке (возвращает `nil`, если `err == nil`), а `log.Err(err)` выводит полное сообщение вместе с этими полями в виде одной группы `error`. `log.Discard()` возвращает логгер-заглушку для тестов.

### Декораторы оборачивания ошибок

`executor` и `tx` поставляются с декораторами `*WithErrWrap`, сгенерированными по шаблону [gowrap/errwrap.tmpl](gowrap/errwrap.tmpl). Они добавляют имя операции в префикс ошибки и сохраняют работу `errors.Is` / `errors.As`:

```go
executor := exec.NewExecutorWithErrWrap(exec.NewExecutor(pool))
txManager := tx.NewManagerWithErrWrap(tx.NewManager(executor))
```

Использование шаблона в другом модуле:

```go
//go:generate gowrap gen -g -p . -i UseCase -t $GOWRAP_TPL -o usecase_with_errwrap.go -v "OpPrefix=orders.UseCase"
```

```bash
GOWRAP_TPL=$(go list -m -f '{{.Dir}}' github.com/D1sordxr/packages)/gowrap/errwrap.tmpl go generate ./...
```

## Обновление

### С v0.4 до v1.0

`v1.0.0` стабилизирует публичный API всех пакетов и унифицирует `kafka` с остальной библиотекой. Сервисы, использующие `app`, `cron`, `ctxutil`, `httpserver`, `log`, `postgres`, `postgres/executor` (через `NewExecutor` / `Querier`), `postgres/tx` (через `NewManager` / `Manager`), `rabbitmq` и `redis`, обновляются без изменений кода, если не ссылаются напрямую на переименованные конкретные типы ниже.

- **`kafka/consumer` и `kafka/producer` объединены в пакет `kafka`.** `NewProducer` и `NewConsumer` возвращают ошибку вместо `panic`, `Consumer` реализует `app.Component`, `kafka.Logger` совместим с `*slog.Logger`, паники в хендлере перехватываются, а offset коммитится только при `nil` от `Handler` (когда задан `GroupID`). `IProducer` удалён.
- **`postgres/executor`:** `ExecutorImpl` переименован в `Impl`, в интерфейс `Executor` добавлен `Begin(ctx) (pgx.Tx, error)`. `NewExecutor(pool)` и `Querier` без изменений.
- **`postgres/tx`:** `ManagerImpl` переименован в `Impl`; `WithTransaction` вызывает `Begin` через `executor` и ограничивает rollback таймаутом 5s. `NewManager(executor)` и `Manager` без изменений.
- **`ctxutil.Value`:** префикс ошибки сокращён с `pkg.ctxutil.Value` до `ctxutil.Value`.
- **`log.Wrap`:** возвращает `nil`, если `err == nil`, и не добавляет `": "` при пустом `msg`.
- Обновлены зависимости: `pgx/v5` v5.13.0, `amqp091-go` v1.17.0, `go-redis/v9` v9.24.1.

<details>
<summary>С v0.3 до v0.4</summary>

В `v0.4.0` пакет `log` переведён с zap на `log/slog`:

- Удалены `log.Default`, `log.Log`, `log.Logger`, `AsyncLogger`, `LogPanic`, `LogGRPC`, зависимости zap и `go-grpc-middleware`. Логгер создаётся через `log.New(cfg, w)` и передаётся явно.
- В `log.Config` остались `Level`, `Format` и `AddSource`; некорректные значения возвращают ошибку из `New`.
- Поля контекста сохраняются через `log.Inject` / `log.Add` вместо строковых ключей (`_request_id`, `_debug`); импорт пакета больше не подписывается на `SIGHUP`.
- `FieldsError` получил `Unwrap` и потерял `Origin`; `Wrap` больше не мутирует поля оборачиваемой ошибки.
- Добавлен zero-alloc `ctxutil.Lookup`.

</details>

<details>
<summary>С v0.2 до v0.3</summary>

В `v0.3.0` переписан слой PostgreSQL, поднята версия Go до 1.27 и добавлены `app`, `cron`, `ctxutil`, `httpserver`, `postgres/tx`, `rabbitmq`, `redis` и `gowrap`:

- Удалён `postgres/uow` — заменён на `tx.Manager.WithTransaction(ctx, fn)`.
- Переписан `postgres/executor`: `NewManager` → `NewExecutor`, `InjectTx`/`ExtractTx` → `InjectTxExecutor`/`GetTxExecutor`, батч-исполнители → `ExecBatch(ctx, *pgx.Batch)`.
- `postgres.NewPool(ctx, cfg)` возвращает `*pgxpool.Pool` и проверяет подключение пингом; удалены `postgres.Pool`, `postgres.Connection` и `Migration`; `ConnectionString()` возвращает экранированный URL `postgres://`.

</details>

## Разработка

```bash
go test -race -shuffle=on ./...
golangci-lint run ./...
```

Интеграционные тесты для `postgres`, `postgres/tx`, `rabbitmq` и `redis` запускаются при наличии соответствующих переменных окружения:

```bash
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:16-alpine
docker run -d --rm --name rabbit -p 55672:5672 rabbitmq:3-alpine
docker run -d --rm --name redis -p 56379:6379 redis:7-alpine

PACKAGES_TEST_POSTGRES_DSN='postgres://postgres:test@localhost:55432/postgres?sslmode=disable' \
PACKAGES_TEST_RABBITMQ_URL='amqp://guest:guest@localhost:55672/' \
PACKAGES_TEST_REDIS_ADDR='localhost:56379' \
	go test -race -shuffle=on ./...
```

Для кодогенерации требуются [`ifacemaker`](https://github.com/vburenin/ifacemaker) и [`gowrap`](https://github.com/hexdigest/gowrap) в `PATH`:

```bash
go generate ./...
```

## CI

[ci.yml](.github/workflows/ci.yml) запускается на push в `main` и pull request (Go 1.27):

- **Build & Test** — проверяет чистоту `go mod tidy`, прогоняет `go build ./...`, `go vet ./...`, `go test -race -shuffle=on -covermode=atomic ./...` и загружает артефакт покрытия.
- **Lint** — проверяет `gofmt -l .` и запускает `golangci-lint v2.16.0` по [.golangci.yml](.golangci.yml).
- **Integration** — поднимает сервис-контейнеры `postgres:16-alpine`, `rabbitmq:3-alpine` и `redis:7-alpine` и прогоняет `go test -race -shuffle=on -v ./postgres ./postgres/tx ./rabbitmq ./redis`.

## Структура репозитория

```text
.github/workflows/     # ci.yml (сборка/тесты, линт, интеграционные сервисы)
app/                   # раннер App, интерфейсы Component и Logger
cron/                  # Worker (app.Component) и интерфейс Handler
ctxutil/               # типобезопасные хелперы контекста (WithValue, Lookup, Value)
gowrap/                # шаблон errwrap.tmpl для декораторов оборачивания ошибок
httpserver/            # net/http-сервер как app.Component
kafka/                 # Producer и Consumer (app.Component) на kafka-go
log/                   # конструктор slog, context handler, FieldsError
postgres/              # Config, NewPool, PoolComponent
  executor/            # Querier, Executor, ExecBatch, декоратор errwrap
  tx/                  # менеджер транзакций в контексте, WithTransaction, декоратор errwrap
rabbitmq/              # Dial, Topology, confirming Publisher, Consumer, ConnectionComponent
redis/                 # Config, NewClient, ClientComponent
.golangci.yml          # конфигурация golangci-lint v2
```

## Технологии

Go 1.27 · log/slog · pgx v5 · amqp091-go · go-redis v9 · segmentio/kafka-go · gowrap · ifacemaker · golangci-lint v2

## Лицензия

MIT, см. [LICENSE](LICENSE).
