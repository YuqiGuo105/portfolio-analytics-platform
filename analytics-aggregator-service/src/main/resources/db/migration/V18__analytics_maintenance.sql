-- Private operational metadata only. Reconciliation never changes projections.
create table analytics_private.maintenance_lease (
    name text primary key,
    owner uuid not null,
    lease_until timestamptz not null
);
create table analytics_private.maintenance_runs (
    id uuid primary key,
    started_at timestamptz not null default now(),
    finished_at timestamptz,
    status text not null check (status in ('RUNNING','SUCCEEDED','FAILED','ABANDONED')),
    report jsonb,
    error_type text
);
create table analytics_private.fact_archives (
    id uuid primary key,
    object_name text not null unique,
    manifest_name text not null unique,
    sha256 char(64) not null,
    row_count integer not null check (row_count > 0),
    compressed_bytes bigint not null check (compressed_bytes > 0),
    created_at timestamptz not null default now()
);
-- Receipts stay while the source fact exists: expiring an object must not cause
-- the same old facts to be archived forever. No new write on the ingest path.
create table analytics_private.fact_archive_receipts (
    event_id text primary key references public.behavior_events(event_id) on delete cascade,
    archive_id uuid not null references analytics_private.fact_archives(id)
);
create index behavior_events_archive_cursor on public.behavior_events(created_at, event_id);
create index maintenance_runs_started on analytics_private.maintenance_runs(started_at);
do $$
declare t text; r text;
begin
    foreach t in array array['maintenance_lease','maintenance_runs','fact_archives','fact_archive_receipts'] loop
        execute format('alter table analytics_private.%I enable row level security', t);
        execute format('revoke all on analytics_private.%I from public', t);
        foreach r in array array['anon','authenticated'] loop
            if exists(select 1 from pg_roles where rolname=r) then
                execute format('revoke all on analytics_private.%I from %I', t, r);
            end if;
        end loop;
    end loop;
end $$;
