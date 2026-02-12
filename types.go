package pgqueue

type EventLog struct {
	ID        int64             `json:"id"`
	Topic     string            `json:"topic"`
	Payload   string            `json:"payload"`
	Headers   map[string]string `json:"headers"`
	CreatedAt string            `json:"created_at"`
}

type EventLogConsumer struct {
	EventLogID int64  `json:"event_log_id"`
	GroupID    string `json:"group_id"`
	CreatedAt  string `json:"created_at"`
}
