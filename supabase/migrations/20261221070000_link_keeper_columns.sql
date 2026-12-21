-- link-keeper bookkeeping columns (ported from the retired chuglii-supabase
-- repo, migration 021 — the live DB already has them; this makes the fleet's
-- boot-time migration apply self-sufficient on fresh runners).
-- workers/link-keeper touches activity-windowed hosts' pages so their
-- inactivity-expiry clocks reset, and records what it saw here.
alter table public.upload_links
  add column if not exists last_touched_at timestamptz,
  add column if not exists last_touch_status text;

-- Keeper picks the oldest-untouched, newest-first; sweep reads the same.
create index if not exists idx_upload_links_keeper_order
  on public.upload_links (last_touched_at asc nulls first, uploaded_at desc);

grant select, update (last_touched_at, last_touch_status)
  on public.upload_links to service_role;
