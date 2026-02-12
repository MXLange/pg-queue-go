package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	pgqueue "github.com/MXLange/pg-queue-go"
	"github.com/joho/godotenv"
)

const (
	topic      = "orders.created"
	runFor     = 10 * time.Second
	sendEvery  = 1 * time.Millisecond
	numOFloops = 100
)

func main() {
	_ = godotenv.Load()

	if err := os.MkdirAll("logs", 0o755); err != nil {
		log.Fatalf("failed to create logs dir: %v", err)
	}

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	logFileName := fmt.Sprintf("logs/sender.%s.%s.log", time.Now().Format("20060102-150405"), hostname)
	logFile, err := os.Create(logFileName)
	if err != nil {
		log.Fatalf("failed to create log file: %v", err)
	}
	defer logFile.Close()
	log.SetOutput(logFile)

	ctx := context.Background()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	queue, err := pgqueue.NewPgQueue(ctx, databaseURL)
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer queue.Close()

	log.Printf("connected to postgres, sending messages to topic '%s' for %s", topic, runFor)

	deadline := time.Now().Add(runFor)
	ticker := time.NewTicker(sendEvery)
	defer ticker.Stop()

	wg := sync.WaitGroup{}

	var sent int64

	for range numOFloops {
		wg.Go(func() {
			for time.Now().Before(deadline) {
				payload := fmt.Sprintf(`{"sequence":%d,"created_at":"%s"}`, sent+1, time.Now().Format(time.RFC3339Nano))
				headers := map[string]string{
					"producer":     "cmd/sender",
					"content-type": "application/json",
				}
				_, err := queue.SendMessage(ctx, topic, payload, headers)
				if err != nil {
					log.Printf("failed to send message: %v", err)
					continue
				}
				atomic.AddInt64(&sent, 1)
			}
		})
	}

	wg.Wait()

	log.Printf("done: sent %d messages in %s", sent, runFor)
}
