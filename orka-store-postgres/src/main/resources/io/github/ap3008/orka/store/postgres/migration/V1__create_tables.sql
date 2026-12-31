create table orka.partition_claim (
  group_id text,
  topic text,
  partition int,
  epoch bigint not null,
  replay_until bigint,
  primary key (group_id, topic, partition)
);

create table orka.held_key (
  group_id text,
  topic text,
  partition int,
  key_hash bytea,
  record_key bytea,
  state text not null,
  started_at timestamptz not null default clock_timestamp(),
  next_attempt_at timestamptz not null,
  lease_token uuid,
  lease_until timestamptz,
  primary key (group_id, topic, partition, key_hash)
);

create index held_key_due on orka.held_key (group_id, topic, next_attempt_at)
  where state = 'WAITING';

create table orka.held_event (
  group_id text,
  topic text,
  partition int,
  record_offset bigint,
  key_hash bytea,
  record_key bytea,
  record_value bytea,
  record_headers bytea,
  record_timestamp bigint,
  record_timestamp_type text,
  record_leader_epoch int,
  state text not null,
  attempts int not null default 0,
  last_error text,
  held_at timestamptz not null,
  finished_at timestamptz,
  skipped_by text,
  skip_reason text,
  primary key (group_id, topic, partition, record_offset)
);

create index held_event_held on orka.held_event (group_id, topic, partition, key_hash, record_offset)
  where state = 'HELD';

create index held_event_done on orka.held_event (group_id, topic, partition, record_offset)
  where state = 'DONE';

create index held_event_skipped on orka.held_event (finished_at)
  where state = 'SKIPPED' and key_hash is not null;
