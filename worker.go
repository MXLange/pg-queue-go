package pgqueue

import (
	"context"
	"log"
)

type Worker struct {
	pgQueue   *PgQueue
	batchSize int
	groupID   string
}

func NewWorker(pgQueue *PgQueue, batchSize int, groupID string) (*Worker, error) {
	if pgQueue == nil {
		return nil, ErrNilDB
	}

	if batchSize <= 0 {
		batchSize = 1
	}

	return &Worker{pgQueue: pgQueue, batchSize: batchSize, groupID: groupID}, nil
}

func (w *Worker) Start(ctx context.Context, topic string, handler func(EventLog) error) {
	for {
		select {
		case <-ctx.Done():
			log.Printf("[worker group=%s topic=%s] context canceled, stopping", w.groupID, topic)
			return
		default:
			eventLogs, tx, err := w.pgQueue.claimEventLogs(ctx, topic, w.batchSize, w.groupID)
			if err != nil {
				log.Printf("[worker group=%s topic=%s] claimEventLogs error: %v", w.groupID, topic, err)
				continue
			}

			for _, eventLog := range eventLogs {
				err = handler(eventLog)
				if err != nil {
					log.Printf("[worker group=%s topic=%s event_id=%d] handler error: %v", w.groupID, topic, eventLog.ID, err)
				}
			}

			err = w.pgQueue.commit(ctx, tx)
			if err != nil {
				log.Printf("[worker group=%s topic=%s] commit error: %v", w.groupID, topic, err)
				continue
			}
		}
	}
}
