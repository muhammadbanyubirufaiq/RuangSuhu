\set ON_ERROR_STOP on
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE CONNECT ON DATABASE ruangsuhu FROM PUBLIC;
CREATE ROLE rs_writer LOGIN PASSWORD :'writer_password';
CREATE ROLE rs_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE ruangsuhu TO rs_writer,rs_reader;
GRANT USAGE ON SCHEMA public TO rs_writer,rs_reader;

CREATE TABLE rooms (
  room_id text PRIMARY KEY, room_name text NOT NULL
);
CREATE TABLE devices (
  device_id text PRIMARY KEY, room_id text NOT NULL REFERENCES rooms(room_id)
);
-- Source + key classify repeat deliveries by stable CSV index or Kafka topic/partition/offset.
CREATE TABLE raw_events (
  raw_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source text NOT NULL CHECK (source IN ('historical','baseline','synthetic','stream')),
  ingest_key text NOT NULL,
  payload text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  first_processed_at timestamptz,
  UNIQUE(source, ingest_key)
);
CREATE TABLE event_results (
  raw_id bigint PRIMARY KEY REFERENCES raw_events(raw_id),
  source text NOT NULL,
  event_id text, device_id text, room_id text REFERENCES rooms(room_id),
  event_time timestamptz, event_time_raw text,
  temperature double precision,
  status text NOT NULL CHECK(status IN ('valid','invalid','duplicate','conflict')),
  reason text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX results_source_status ON event_results(source,status);
CREATE INDEX results_time ON event_results(source,event_time);
CREATE TABLE room_summary (
  source text NOT NULL, room_id text NOT NULL REFERENCES rooms(room_id),
  count bigint NOT NULL, average double precision NOT NULL,
  minimum double precision NOT NULL, maximum double precision NOT NULL,
  PRIMARY KEY(source,room_id)
);
CREATE TABLE room_windows (
  source text NOT NULL, room_id text NOT NULL REFERENCES rooms(room_id),
  window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
  count bigint NOT NULL, average double precision NOT NULL,
  minimum double precision NOT NULL, maximum double precision NOT NULL,
  PRIMARY KEY(source,room_id,window_start)
);
CREATE TABLE pipeline_runs (
  run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  component text NOT NULL, source text NOT NULL,
  status text NOT NULL CHECK(status IN ('running','success','failed')),
  started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz,
  elapsed_ms double precision, received integer, processed integer,
  valid integer, invalid integer, duplicate integer, conflict integer,
  message text
);
CREATE INDEX pipeline_runs_time ON pipeline_runs(started_at DESC);
CREATE TABLE notifications (
  notification_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at timestamptz DEFAULT now() NOT NULL,
  component text NOT NULL, severity text NOT NULL, message text NOT NULL
);
CREATE VIEW processed_readings AS SELECT * FROM event_results WHERE status='valid';
CREATE VIEW quarantine AS SELECT * FROM event_results WHERE status IN ('invalid','conflict');
CREATE VIEW quality_summary AS
SELECT source,count(*) AS total,
       count(*) FILTER (WHERE status='valid') AS valid,
       count(*) FILTER (WHERE status='invalid') AS invalid,
       count(*) FILTER (WHERE status='duplicate') AS duplicate,
       count(*) FILTER (WHERE status='conflict') AS conflict
FROM event_results GROUP BY source;
GRANT SELECT,INSERT,UPDATE,DELETE ON rooms,devices,raw_events,event_results,room_summary,room_windows,pipeline_runs,notifications TO rs_writer;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA public TO rs_writer;
GRANT SELECT ON processed_readings,quarantine,quality_summary TO rs_writer;
GRANT SELECT ON rooms,devices,event_results,room_summary,room_windows,pipeline_runs,notifications,processed_readings,quarantine,quality_summary TO rs_reader;
CREATE VIEW raw_preview AS SELECT raw_id,source,ingest_key,payload,received_at,first_processed_at FROM raw_events;
GRANT SELECT ON raw_preview TO rs_reader,rs_writer;

-- A distinct sink keeps the streaming snapshot refresh independent of batch.
CREATE TABLE sensor_batch_10m (
  room_id text REFERENCES rooms(room_id),
  window_start timestamptz NOT NULL,
  window_end timestamptz NOT NULL CHECK(window_end=window_start+interval '10 minutes'),
  samples bigint NOT NULL CHECK(samples>0),
  average double precision NOT NULL, minimum double precision NOT NULL,
  maximum double precision NOT NULL, fingerprint text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(room_id,window_start)
);
GRANT SELECT,INSERT,UPDATE,DELETE ON sensor_batch_10m TO rs_writer;
GRANT SELECT ON sensor_batch_10m TO rs_reader;
