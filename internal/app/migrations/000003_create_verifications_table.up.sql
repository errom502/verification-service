create table if not exists verifications(
    id uuid not null primary key default uuid_generate_v4(),
    user_ext_id varchar(255) not null,
    provider_type smallint not null,
    target text not null,
    secret text not null,
    status smallint not null,
    expires_at timestamptz not null,
    verified_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz null
);

create unique index if not exists idx_verifications_user_ext_id_provider_type_target_id_pending on verifications(user_ext_id,provider_type,target) where status = 1;
create index if not exists idx_verifications_user_ext_id on verifications(user_ext_id);
create index if not exists idx_verifications_created_at_id on verifications(created_at asc, id);

create or replace trigger update_verifications_updated_on
    before update
    on
        verifications
    for each row
execute procedure auto_update_column();