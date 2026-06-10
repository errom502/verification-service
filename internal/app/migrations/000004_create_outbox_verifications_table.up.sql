create table if not exists outbox_verifications(
    id uuid not null primary key default uuid_generate_v4(),
    event_type text not null,
    payload jsonb not null,
    status smallint not null,

    attempts int not null default 0,
    next_retry_at timestamptz null,

    sent_at timestamptz null,
    
    locked_until timestamptz null,
    locked_by text null,
    
    created_at timestamptz not null default now(),
    updated_at timestamptz null
);

create index if not exists idx_outbox_verifications_pending_retry
    on outbox_verifications (next_retry_at, locked_until, created_at)
    where status = 1;

create index if not exists idx_outbox_verifications_cleanup
    on outbox_verifications (created_at asc)
    where status in (2, 3);

create or replace trigger update_outbox_verifications_updated_on
    before update
    on
        outbox_verifications
    for each row
execute procedure auto_update_column();