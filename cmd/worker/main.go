package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	pgqueue "github.com/MXLange/pg-queue-go"
	"github.com/joho/godotenv"
)

const (
	topic       = "orders.created"
	groupID     = "example-consumer-group"
	workerCount = 3
	batchSize   = 300
)

var dupMap sync.Map
var processedCount int64

func workerHandler(workerID int) func(pgqueue.EventLog) error {
	return func(event pgqueue.EventLog) error {
		if _, loaded := dupMap.LoadOrStore(event.ID, struct{}{}); loaded {
			log.Printf("[worker-%d] duplicate event id=%d topic=%s payload=%s", workerID, event.ID, event.Topic, event.Payload)
			return nil
		}
		atomic.AddInt64(&processedCount, 1)
		// log.Printf("[worker-%d] processed event id=%d topic=%s payload=%s", workerID, event.ID, event.Topic, event.Payload)
		// for k, v := range event.Headers {
		// 	log.Printf("[worker-%d] header: %s=%s", workerID, k, v)
		// }
		return nil
	}
}

func main() {
	_ = godotenv.Load()

	if err := os.MkdirAll("logs", 0o755); err != nil {
		log.Fatalf("failed to create logs dir: %v", err)
	}

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	logFileName := fmt.Sprintf("logs/worker.%s.%s.log", time.Now().Format("20060102-150405"), hostname)
	logFile, err := os.Create(logFileName)
	if err != nil {
		log.Fatalf("failed to create log file: %v", err)
	}
	defer logFile.Close()
	log.SetOutput(io.MultiWriter(os.Stdout, logFile))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	queue, err := pgqueue.NewPgQueue(ctx, databaseURL)
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer queue.Close()

	log.Printf("connected to postgres, starting %d workers to consume messages from topic '%s' for group '%s'", workerCount, topic, groupID)

	var wg sync.WaitGroup
	for i := 1; i <= workerCount; i++ {
		worker, err := pgqueue.NewWorker(queue, batchSize, groupID)
		if err != nil {
			log.Fatalf("failed to create worker %d: %v", i, err)
		}

		wg.Add(1)
		go func(workerID int, w *pgqueue.Worker) {
			defer wg.Done()
			w.Start(ctx, topic, workerHandler(workerID))
		}(i, worker)
	}

	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		var last int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				current := atomic.LoadInt64(&processedCount)
				rate := current - last
				last = current
				log.Printf("worker throughput: %d messages/s (total=%d)", rate, current)
			}
		}
	}()

	<-ctx.Done()
	log.Print("shutting down workers...")
	wg.Wait()
	log.Print("workers stopped")
}
