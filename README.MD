# pg-queue

A simple PostgreSQL-based queue for Go, with `topic` consumption and `group_id` control (consumer-group style).

## What the library does

- Publishes events to the `event_log` table.
- Consumes events in batches using `Worker`.
- Tracks consumption per group in `event_log_consumers`.
- Uses claim-before-process semantics per `(event_log_id, group_id)`.

## Requirements

- Go `1.25.7`
- PostgreSQL

## Installation

```bash
go get github.com/MXLange/pg-queue-go
```

## Database

Create tables with the SQL in `db/db.sql`.

Example:

```bash
psql "$DATABASE_URL" -f db/db.sql
```

## Basic usage

### 1. Initialize connection

```go
ctx := context.Background()

queue, err := pgqueue.NewPgQueue(ctx, os.Getenv("DATABASE_URL"))
if err != nil {
    log.Fatal(err)
}
defer queue.Close()
```

### 2. Publish message

```go
id, err := queue.SendMessage(ctx, "orders.created", `{"order_id":123}`, map[string]string{
    "content-type": "application/json",
    "source": "example",
})
if err != nil {
    log.Fatal(err)
}
log.Println("event id:", id)
```

### 3. Consume with worker

```go
worker, err := pgqueue.NewWorker(queue, 10, "billing-service")
if err != nil {
    log.Fatal(err)
}

worker.Start(ctx, "orders.created", func(event pgqueue.EventLog) error {
    log.Printf("processing id=%d payload=%s", event.ID, event.Payload)
    return nil
})
```

## Worker behavior

- Runs continuously until `ctx` is canceled.
- Claims events before processing.
- If `batchSize <= 0`, worker falls back to `1`.

## Project structure

- `db.go`: connection, publish, claim, and transaction operations.
- `worker.go`: consumer loop.
- `types.go`: event types.
- `errors.go`: library errors.
- `db/db.sql`: schema.

## Current limitations

- No backoff/sleep when no messages are available.
- No automatic retries, DLQ, or reprocessing policy.
- No built-in schema migrations/versioning.
