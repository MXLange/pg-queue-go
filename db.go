package pgqueue

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PgQueue struct {
	pg *pgxpool.Pool
}

func NewPgQueue(ctx context.Context, pgURL string) (*PgQueue, error) {
	pg, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		return nil, err
	}

	err = pg.Ping(ctx)
	if err != nil {
		return nil, err
	}

	return &PgQueue{pg: pg}, nil
}

func (pgQueue *PgQueue) Close() {
	pgQueue.pg.Close()
}

// SendMessage inserts a new event log into the database. It returns the ID of the newly created event log and an error if the operation fails.
func (pgQueue *PgQueue) SendMessage(ctx context.Context, topic string, payload string, headers map[string]string) (int64, error) {
	if headers == nil {
		headers = map[string]string{}
	}

	headersJSON, err := json.Marshal(headers)
	if err != nil {
		return 0, err
	}

	query := `
		INSERT INTO event_log (topic, payload, headers)
		VALUES ($1, $2, $3::jsonb)
		RETURNING id
	`
	var id int64
	err = pgQueue.pg.QueryRow(ctx, query, topic, payload, headersJSON).Scan(&id)
	return id, err
}

// claimEventLogs atomically claims a batch for a group and returns only the claimed rows.
// This enforces claim-before-process semantics for each (event_log_id, group_id).
func (pgQueue *PgQueue) claimEventLogs(ctx context.Context, topic string, limit int, groupId string) ([]EventLog, *pgx.Tx, error) {
	tx, err := pgQueue.pg.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}

	query := `
		WITH candidates AS (
			SELECT e.id, e.topic, e.payload, e.headers, e.created_at::text AS created_at
			FROM event_log e
			WHERE e.topic = $1
			  AND NOT EXISTS (
				SELECT 1
				FROM event_log_consumers c
				WHERE c.event_log_id = e.id
				  AND c.group_id = $3
			  )
			ORDER BY e.id
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		),
		claimed AS (
			INSERT INTO event_log_consumers (event_log_id, group_id)
			SELECT c.id, $3
			FROM candidates c
			ON CONFLICT (event_log_id, group_id) DO NOTHING
			RETURNING event_log_id
		)
		SELECT c.id, c.topic, c.payload, c.headers, c.created_at
		FROM candidates c
		INNER JOIN claimed cl ON cl.event_log_id = c.id
		ORDER BY c.id
	`

	rows, err := tx.Query(ctx, query, topic, limit, groupId)
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, nil, err
	}
	defer rows.Close()

	var eventLogs []EventLog
	for rows.Next() {
		var e EventLog
		var headersJSON []byte
		if err := rows.Scan(&e.ID, &e.Topic, &e.Payload, &headersJSON, &e.CreatedAt); err != nil {
			_ = tx.Rollback(ctx)
			return nil, nil, err
		}
		if len(headersJSON) == 0 {
			e.Headers = map[string]string{}
		} else if err := json.Unmarshal(headersJSON, &e.Headers); err != nil {
			_ = tx.Rollback(ctx)
			return nil, nil, err
		}
		if e.Headers == nil {
			e.Headers = map[string]string{}
		}
		eventLogs = append(eventLogs, e)
	}

	if err := rows.Err(); err != nil {
		_ = tx.Rollback(ctx)
		return nil, nil, err
	}

	return eventLogs, &tx, nil
}

// markEventLogConsumed marks an event log as consumed for a given group ID. It returns an error if the operation fails.
func (pgQueue *PgQueue) markEventLogConsumed(ctx context.Context, tx *pgx.Tx, eventLogID int64, groupID string) error {
	query := `
		INSERT INTO event_log_consumers (event_log_id, group_id)
		VALUES ($1, $2)
		ON CONFLICT (event_log_id, group_id) DO NOTHING
	`
	_, err := (*tx).Exec(ctx, query, eventLogID, groupID)
	return err
}

// markEventLogConsumedBatch marks a batch of event logs as consumed for a given group ID. It returns a slice of event log IDs that failed to be marked as consumed.
func (pgQueue *PgQueue) markEventLogConsumedBatch(ctx context.Context, tx *pgx.Tx, eventLogIDs []int64, groupID string) []int64 {
	batch := &pgx.Batch{}
	query := `
		INSERT INTO event_log_consumers (event_log_id, group_id)
		VALUES ($1, $2)
		ON CONFLICT (event_log_id, group_id) DO NOTHING
	`
	for _, eventLogID := range eventLogIDs {
		batch.Queue(query, eventLogID, groupID)
	}

	br := (*tx).SendBatch(ctx, batch)
	defer br.Close()

	var failBatch []int64

	for _, eventLogID := range eventLogIDs {
		if _, err := br.Exec(); err != nil {
			if failBatch == nil {
				failBatch = make([]int64, 0, len(eventLogIDs))
			}
			failBatch = append(failBatch, eventLogID)
		}
	}

	return failBatch
}

// commit commits the transaction. It returns an error if the operation fails.
func (pgQueue *PgQueue) commit(ctx context.Context, tx *pgx.Tx) error {
	return (*tx).Commit(ctx)
}

// rollback rolls back the transaction. It returns an error if the operation fails.
func (pgQueue *PgQueue) rollback(ctx context.Context, tx *pgx.Tx) error {
	return (*tx).Rollback(ctx)
}
