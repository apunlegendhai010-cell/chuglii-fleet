-- 022-processing-queue.sql
-- Dedicated processing node (node-6) architecture:
--   recording nodes  -> record, upload ONLY to master-archive hosts, enqueue here
--   processing node  -> download from a master archive, ffmpeg-process, upload
--                       to all playback video hosts, save links, mark done
--
-- One row per recording handed off to the processing node.
create table if not exists public.processing_queue (
  id uuid primary key default gen_random_uuid(),
  filename text not null unique,
  username text not null default '',
  file_hash text not null default '',
  filesize bigint not null default 0,
  duration double precision not null default 0,
  status text not null default 'pending',   -- pending | processing | done | failed
  attempts int not null default 0,
  error text not null default '',
  claimed_by text not null default '',
  claimed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_processing_queue_status
  on public.processing_queue (status, created_at);

grant select, insert, update, delete on public.processing_queue to service_role;
grant select, insert, update, delete on public.processing_queue to authenticated;

-- Node roles: 'recorder' (default, receives channel assignments) or
-- 'processor' (dedicated processing node — never assigned a channel).
alter table public.nodes
  add column if not exists role text not null default 'recorder';
