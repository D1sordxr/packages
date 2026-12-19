# packages

[English](README.md) · Русский

Переиспользуемая инфраструктура для Go-сервисов: жизненный цикл приложения, пул PostgreSQL
с транзакциями в контексте, RabbitMQ, Redis, HTTP-сервер, cron-воркеры, Kafka и хелперы для логирования.

```sh
go get github.com/D1sordxr/packages@v1.0.0
```

Требуется Go 1.27. Обновляетесь? См. [Обновление с v0.4](#обновление-с-v04),
[Обновление с v0.3](#обновление-с-v03) и [Обновление с v0.2](#обновление-с-v02).

## Пакеты

| Пакет | Назначение |
|---|---|
| `app` | Запускает `Component` конкурентно и останавливает их в обратном порядке с таймаутом |
| `postgres` | Создание `pgxpool` из `Config`, `PoolComponent` для health-check'ов и graceful close |
| `postgres/executor` | Выбирает исполнитель запросов из контекста: активную транзакцию или пул |
| `postgres/tx` | Менеджер транзакций: `WithTransaction(ctx, fn)` |
| `rabbitmq` | Подключение с ретраями, декларация топологии, `Publisher` с confirm-режимом, `Consumer` и `ConnectionComponent` |
| `redis` | Создание клиента `go-redis` из `Config`, `ClientComponent` для health-check'ов и graceful close |
| `httpserver` | `net/http`-сервер как `Component`; graceful shutdown по `Shutdown` или отмене контекста |
| `cron` | `Worker`, запускающий группу фоновых обработчиков как один `Component` |
| `ctxutil` | Типобезопасные значения в контексте с ключом по типу |
| `kafka` | `Producer` и `Consumer` (`app.Component`) поверх `segmentio/kafka-go` |
| `log` | `*slog.Logger` из `Config`, request-scoped поля в контексте, ошибки с полями для логов |
| `gowrap` | Шаблон `gowrap`, оборачивающий возвращаемые ошибки именем операции |

## Использование

```go
import (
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

`postgres.Config`, `redis.Config`, `rabbitmq.Config`, `kafka.ProducerConfig`, `kafka.ConsumerConfig`,
`httpserver.Config` и `log.Config` содержат `yaml`-теги и могут напрямую встраиваться в конфиг
сервиса. Если задан `postgres.Config.DSN`, он используется вместо отдельных полей.

### Компоненты

```go
type Component interface {
	Start(ctx context.Context) error    // блокируется до отмены ctx или вызова Shutdown
	Shutdown(ctx context.Context) error // освобождает ресурсы в пределах дедлайна ctx
}
```

`App` завершает работу при отмене `ctx`, при возврате ошибки любым компонентом или когда все
компоненты завершились сами. `*slog.Logger` удовлетворяет интерфейсу `app.Logger`.

### Транзакции

Репозитории берут исполнитель запросов из текущего контекста, поэтому один и тот же код
работает и внутри, и вне транзакции:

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

- Ошибка или паника в `fn` откатывает транзакцию (с таймаутом 5s, даже если `ctx` уже отменён).
- Вложенный `WithTransaction` присоединяется к внешней транзакции; коммитит только самый внешний вызов.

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

// Consumer реализует app.Component и дожидается завершения текущего сообщения при остановке.
a := app.New(log, consumer)
```

### HTTP-сервер

`httpserver.Server` слушает `Config.Addr` и обслуживает запросы до вызова `Shutdown` или отмены
контекста, переданного в `Start`. В обоих случаях сервер перестаёт принимать новые соединения и
дожидается завершения активных запросов: при `Shutdown` — в пределах дедлайна переданного `ctx`,
при отмене `Start` — в пределах `Config.ShutdownTimeout` (по умолчанию 10s). `ReadHeaderTimeout`
по умолчанию равен 5s; остальные таймауты отключены, пока не заданы. `Addr()` возвращает фактический
адрес прослушивания, что удобно при использовании `":0"` в тестах.

### Логирование

`log.New` собирает `*slog.Logger` (JSON или text), чей handler добавляет поля из контекста в каждую
запись, залогированную через `*Context`-методы. `Inject` создаёт изменяемый набор полей; `Add`
дополняет его глубже по стеку вызовов, и вызывающая сторона тоже видит добавленные поля — например,
логгер запроса может записать `user_id`, полученный позже в аутентификации:

```go
logger, err := log.New(log.Config{Level: "debug", Format: log.FormatText}, os.Stdout)

ctx = log.Inject(ctx, "request_id", requestID)
log.Add(ctx, "user_id", userID)
logger.InfoContext(ctx, "request handled")
```

`log.Wrap` прикрепляет поля к ошибке (возвращает `nil`, если `err == nil`), а `log.Err(err)` выводит
полное сообщение вместе с этими полями в виде одной группы `error`. `log.Discard()` возвращает
логгер-заглушку для тестов.

### Декораторы оборачивания ошибок

`executor` и `tx` поставляются с декораторами `*WithErrWrap`, сгенерированными по шаблону
`gowrap/errwrap.tmpl`. Они добавляют имя операции в префикс ошибки и сохраняют работу `errors.Is`:

```go
executor := exec.NewExecutorWithErrWrap(exec.NewExecutor(pool))
txManager := tx.NewManagerWithErrWrap(tx.NewManager(executor))
```

Использование шаблона в собственном модуле:

```go
//go:generate gowrap gen -g -p . -i UseCase -t $GOWRAP_TPL -o usecase_with_errwrap.go -v "OpPrefix=orders.UseCase"
```

```sh
GOWRAP_TPL=$(go list -m -f '{{.Dir}}' github.com/D1sordxr/packages)/gowrap/errwrap.tmpl go generate ./...
```

## Обновление с v0.4

v1.0.0 стабилизирует публичный API всех пакетов и унифицирует `kafka` с остальной библиотекой.
Сервисы, использующие `app`, `cron`, `ctxutil`, `httpserver`, `log`, `postgres`, `postgres/executor`
(через `NewExecutor` / `Querier`), `postgres/tx` (через `NewManager` / `Manager`), `rabbitmq` и
`redis`, обновляются без изменений кода, если не ссылаются напрямую на переименованные конкретные типы ниже.

- **`kafka/consumer` и `kafka/producer` объединены в пакет `kafka`.** `NewProducer` и `NewConsumer`
  возвращают ошибку вместо `panic`, `Consumer` реализует `app.Component`, `kafka.Logger` совместим
  с `*slog.Logger`, паники в хендлере перехватываются, а offset коммитится только при `nil` от
  `Handler` (когда задан `GroupID`). Интерфейс `IProducer` удалён.
- **`postgres/executor`:** `ExecutorImpl` переименован в `Impl`, в интерфейс `Executor` добавлен
  `Begin(ctx) (pgx.Tx, error)`. `NewExecutor(pool)` и `Querier` без изменений.
- **`postgres/tx`:** `ManagerImpl` переименован в `Impl`; `WithTransaction` вызывает `Begin` через
  `executor` и ограничивает rollback таймаутом 5s. `NewManager(executor)` и `Manager` без изменений.
- **`ctxutil.Value`:** префикс ошибки сокращён с `pkg.ctxutil.Value` до `ctxutil.Value`.
- **`log.Wrap`:** возвращает `nil`, если `err == nil`, и не добавляет `": "` при пустом `msg`.
- Обновлены зависимости: `pgx/v5` v5.13.0, `amqp091-go` v1.17.0, `go-redis/v9` v9.24.1.

## Обновление с v0.3

В v0.4.0 пакет `log` переведён с zap на `log/slog`; остальные пакеты без изменений.

- Удалены `log.Default`, `log.Log`, `log.Logger`, `AsyncLogger`, `LogPanic` и адаптер `LogGRPC`
  вместе с зависимостями zap и go-grpc-middleware. Создавайте `*slog.Logger` через `log.New(cfg, w)`
  и передавайте явно; он удовлетворяет `app.Logger`.
- В `log.Config` остались только `Level`, `Format` и `AddSource`. Некорректный уровень или формат
  возвращают ошибку из `New` вместо nil-логгера.
- Поля контекста больше не читаются по строковым ключам вроде `_request_id`: сохраняйте их через
  `log.Inject` и `log.Add`. Переключатель `_debug` в контексте удалён; фильтрация идёт только по уровню.
- Импорт пакета больше не подписывается на `SIGHUP`.
- `FieldsError` получил `Unwrap`, поэтому `errors.As` и `errors.Is` проходят сквозь него; `Origin`
  удалён. `Wrap` больше не мутирует поля оборачиваемой ошибки.
- `ctxutil.Lookup` читает значение из контекста без аллокаций при отсутствии ключа.
- Подняты минимальные версии зависимостей для закрытия известных уязвимостей: `pgx` v5.11.0,
  `amqp091-go` v1.15.0, `golang.org/x/text` v0.42.0.

## Обновление с v0.2

В v0.3.0 переписана часть PostgreSQL и поднята версия Go; остальные пакеты новые.

- Требуется **Go 1.27** (в v0.2 требовался Go 1.23).
- **Удалён `postgres/uow`.** Вместо `BeginWithTx` / `Commit` / `Rollback` используйте
  `tx.Manager.WithTransaction(ctx, fn)`: при `nil` транзакция коммитится, при ошибке или панике —
  откатывается. Вложенные вызовы присоединяются к внешней транзакции.
- **Переписан `postgres/executor`.** `executor.NewManager(pool)` стал `executor.NewExecutor(pool)`;
  репозитории по-прежнему вызывают `GetExecutor(ctx)` и должны зависеть от узкого `executor.Querier`.
  `InjectTx` / `ExtractTx` переименованы в `InjectTxExecutor` / `GetTxExecutor`; батч-исполнители
  заменены на `ExecBatch(ctx, *pgx.Batch)`.
- **`postgres.NewPool(ctx, cfg)`** возвращает `*pgxpool.Pool` и ошибку, проверяя соединение через ping;
  `postgres.Pool` и `postgres.Connection` удалены. Для закрытия пула на shutdown регистрируйте
  `postgres.NewPoolComponent` в `app`.
- **`postgres.Config`** получил `DSN`, `SSLMode` и настройки пула; `Migration` удалён, так как
  библиотека не запускает миграции. `ConnectionString()` теперь возвращает экранированный URL
  `postgres://` вместо строки `key=value`.
- Новые пакеты: `app`, `cron`, `ctxutil`, `httpserver`, `postgres/tx`, `rabbitmq`, `redis`, `gowrap`.
  `kafka` и `log` без изменений.

## Разработка

```sh
go test -race -shuffle=on ./...
golangci-lint run ./...
```

Интеграционные тесты `postgres`, `postgres/tx`, `rabbitmq` и `redis` запускаются только при наличии
сервисов:

```sh
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:16-alpine
docker run -d --rm --name rabbit -p 55672:5672 rabbitmq:3-alpine
docker run -d --rm --name redis -p 56379:6379 redis:7-alpine

PACKAGES_TEST_POSTGRES_DSN='postgres://postgres:test@localhost:55432/postgres?sslmode=disable' \
PACKAGES_TEST_RABBITMQ_URL='amqp://guest:guest@localhost:55672/' \
PACKAGES_TEST_REDIS_ADDR='localhost:56379' \
	go test -race -shuffle=on ./...
```

Для кодогенерации требуются [`ifacemaker`](https://github.com/vburenin/ifacemaker) и
[`gowrap`](https://github.com/hexdigest/gowrap) в `PATH`:

```sh
go generate ./...
```
