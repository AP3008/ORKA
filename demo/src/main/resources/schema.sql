create table if not exists ledger (
  event_id uuid primary key,
  customer text not null,
  amount numeric(12, 2) not null,
  sequence_number bigint not null
);
