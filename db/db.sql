CREATE TABLE event_log (
  id         bigserial PRIMARY KEY,
  topic      text NOT NULL,
  payload    text NOT NULL,
  headers    jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX event_log_topic_id_idx ON event_log(topic, id);

CREATE TABLE event_log_consumers (
    event_log_id bigint not null,
    group_id text not null,
    created_at timestamptz not null default now(),
    foreign key (event_log_id) references event_log (id) on delete cascade,
    primary key (event_log_id, group_id)
);
