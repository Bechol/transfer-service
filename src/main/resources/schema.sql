create table if not exists account (
    id uuid primary key,
    balance numeric(19, 2) not null
);

create table if not exists transfer_record (
    id uuid primary key,
    idempotency_key varchar(255) not null,
    from_account_id uuid not null,
    to_account_id uuid,
    amount numeric(19, 2) not null,
    currency varchar(255),
    status varchar(32) not null
);

create table if not exists transfer_idempotency (
    client_id uuid not null,
    idempotency_key varchar(255) not null,
    transfer_id uuid not null references transfer_record(id) deferrable initially deferred,
    request_amount text not null,
    primary key (client_id, idempotency_key)
);

create table if not exists transfer_outbox (
    event_id uuid primary key,
    transfer_id uuid not null unique references transfer_record(id),
    next_attempt_at timestamptz not null default now(),
    claim_token uuid,
    published_at timestamptz
);

create index if not exists transfer_outbox_due
    on transfer_outbox (next_attempt_at, event_id) where published_at is null;
