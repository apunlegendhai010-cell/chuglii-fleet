# Single-repo matrix fleet plan — 5 recorder + 5 processor + 1 supabase + 1 scraper

Status: PLAN (not implemented yet)
Target repo: `apunlegendhai010-cell/chuglii-backend` (branch `main`, local `backend/`).
If the single repo is a different repo, the same plan applies with names swapped.

## 1. Target architecture (12 long-lived jobs in ONE repo)

| Workflow in single repo | Jobs | Runners | Source currently |
|---|---|---|---|
| `.github/workflows/secure-rdp.yml` | 5 recorder matrix `node-1..node-5` | windows-latest (2x) | already matrix in `chuglii-backend` |
| `.github/workflows/processor.yml` | 5 processor matrix `node-6..node-10` | windows-latest (2x) | already matrix in `chuglii-backend`, default 1 node |
| `.github/workflows/supabase-host.yml` | 1 `supabase` job (never 2 at once) | ubuntu-latest | `chuglii-supabase` (branch `master`) |
| `.github/workflows/scrapers-auto-sync.yml` | 1 `scrape-fleet` job (+ tiny `guard` job) | ubuntu-latest | `chuglii-scraper` (branch `main`) |

Per-role semantics stay identical to today. DB schema unchanged.
All four workflows use the same `workflow_dispatch` input name
`triggered_by`, so node-watchman can dispatch all of them with one body.

## 2. Current-state audit

### A. Already matrix-ready in `chuglii-backend`
- `secure-rdp.yml` has `prepare` + `RECORDER_NODES` matrix + `nodes` input.
- `processor.yml` has `prepare` + `PROCESSOR_NODES` matrix, leader/shard
  outputs, and a one-time `schedule-next` job.
- `processnode` claims jobs atomically, multi-shard leader maintenance,
  boot-requeue scoped to own node id, stale-claim timeout.
- Coordinator excludes `role='processor'`; detectNodeID/CookieSettingsKey/
  stagger prefer `NODE_ID`; loadDotEnv does not override workflow env.

### B. Recorder/processor blockers (must fix)
1. **Per-job self-dispatch storm** — `keep-alive.ps1` ends with
   `gh workflow run secure-rdp.yml`; 5 matrix jobs queue 5 runs.
2. **Run arbiter cancels the legitimate queued next run** — queued-run cancel
   in `keep-alive.ps1` kills the replacement run while the batch is still
   running. Gate all `gh run` sweeps + cancels to one leader job; remove
   queued-run cancellation; one `schedule-next` job chains the next batch.
3. **Processor `max-parallel: 4`** — 5th processor shard waits a full ~5h
   session. Set `max-parallel` >= number of processors (e.g. 8).
4. **Processor default list** — `prepare` fallback is `vars.NODE_ID || 'node-6'`.
   Replace with 5 processor IDs; don't depend on `vars.NODE_ID`.
5. **Tailscale hostname collision** — `parallel-setup.ps1` uses
   `--hostname=github-rdp-$runId`; all 5 matrix jobs share `GITHUB_RUN_ID`.
   Include `NODE_ID` (sanitized) in the hostname.
6. **Missing NODE_ID falls back to repo name** — all 5 jobs would register the
   same node id and double-record. Add prepare validation + Go fail-fast when
   `GITHUB_ACTIONS=true`; only use repo suffix fallback when repo matches
   `node-*`.
7. **Pool mode auto-detect** — single repo name (`chuglii-backend`) does not
   contain `node-`, so `detectPoolMode()` returns `isolated`. Set explicit
   `CHANNEL_POOL_MODE: ${{ vars.CHANNEL_POOL_MODE || 'pooled' }}`.
8. **Role persistence** — recorder registration omits `role`; a node id that
   was `role='processor'` is skipped by the controller forever. Set
   `Role: "recorder"` in `coordinator.Register`; validate disjoint ID lists.
9. **Upload-host pressure ×5** — `uploader/concurrency.go` only scales master
   hosts by `PROCESSOR_SHARD_COUNT`; playback/image hosts stay at 16/24-way
   per shard → 5x fleet-wide. Scale all processor-used host semaphores.
10. **Cache/artifact collisions + 10 GB repo cache quota** — identical cache
    save keys across matrix jobs; `tunnel-url` artifact name duplicated;
    5 processor master caches at 2 GB already fill the 10 GB repo cache. Use
    per-node keys or leader-only shared saves; shrink master cache budget;
    unique artifact names (`tunnel-url-${{ matrix.node }}`).
11. **Dark-run bailout dispatch** — remove per-job `gh workflow run` from the
    bailout; let `schedule-next` (or watchman) chain. Node is idle until batch
    end; controller rebalances its channels after the 20m reclaim grace.
12. **Init/arbiter API calls ×5** — gate to one matrix leader job.
13. **Shared GITHUB_RUN_ID** — only used as CI boolean + `instance_label`
    fallback. Fix instance_label to include NODE_ID; stagger already uses
    NODE_ID.
14. **"node-6" hardcoded strings** — `processnode.DefaultConfig.NodeID`,
    alert messages, summary fallback, workflow title/comments → use
    `cfg.NodeID` / generic processor wording.
15. **Transition duplicate-node risk** — old per-repo workflows MUST be
    disabled before the matrix recorder fleet starts with the same node ids.

### C. Supabase job migration blockers (from `chuglii-supabase`)
1. **Repo/branch change** — old repo is `chuglii-supabase` branch **master**;
   target is `chuglii-backend` branch **main**.
   - Hardcoded branch at `supabase-host.yml` ~line 1933 `.session-stop` API
     call uses `?ref=master` → change to `main` / `$GITHUB_REF_NAME`.
   - Update header "Repository:" comment; watchman config branch must be main.
2. **Directory/path collision** — workflow env is
   `SUPABASE_DIR: ./supabase`, `BACKUP_FILE: ./supabase/supabase-state.tar.zst`;
   backend repo already has `supabase/` (its DB migrations). Cannot copy the
   stack to `./supabase`.
   - Port the supabase repo's `supabase/` tree (76 tracked files, 580 KB) to
     `infra/supabase/`.
   - Update `SUPABASE_DIR: ./infra/supabase`,
     `BACKUP_FILE: ./infra/supabase/supabase-state.tar.zst`, the hardcoded
     pgdata cache paths at lines ~178 and ~2138
     (`supabase/supabase-pgdata.tar.zst` → `infra/supabase/...`).
     Restore/save paths using `${{ env.BACKUP_FILE }}` update automatically.
   - Audit every workflow shell step that assumes cwd (`cd "$SUPABASE_DIR"`
     vs root-relative `./supabase-state.tar.zst`, `volumes/functions`,
     `git checkout -- volumes/functions/`) — most run after `cd`, verify each.
   - Add scoped `.gitignore` rules in backend for the stack runtime data
     (`.env`, `*.tar.zst`, `volumes/db/data`, `volumes/storage`,
     `volumes/redis/data`, `db-backups`, `.cf-creds`, `pgsodium_root.key`,
     `.state-settings.env`, etc.) so data/secrets can never be committed.
   - Copy only git-tracked files from `chuglii-supabase` (volumes runtime dirs
     are ignored there).
3. **State continuity (critical)** — the supabase run restores DB state from a
   rolling GitHub Release (`live-backup`), Actions cache, Cloudflare KV, and
   **HuggingFace backup**. In the new repo the release and Actions cache are
   empty, so the first session MUST restore from HF.
   - Before cutover verify `HF_TOKEN`, `HF_REPO` (var or secret) exist in the
     single repo and the HF manifest is fresh.
   - Optional extra safety: download `live-backup` asset from the old repo and
     create the same release/asset in the new repo before first boot.
   - Ensure `SUPABASE_DIR` `.env` built from `.env.example` still finds it
     after relocation (it is copied inside `SUPABASE_DIR`).
4. **Shared repo cache quota** — `utils/prune-caches.sh` is prefix-safe
   (`supabase-db-`, `supabase-pgdata-`, `docker-images-` only, so it cannot
   delete recorder/processor caches), BUT its policy keeps 5 state archives +
   2 pgdata + 2 docker-image caches, and archives can reach ~1 GB
   (`HF_MAX_ARCHIVE_MB=1024`). That can exceed the repo's entire 10 GB cache
   and evict recorder/processor caches.
   - Lower `KEEP` to 1-2 (or disable supabase Actions cache saves now that HF
     is the primary backup / make cache fallback-only).
5. **Supabase auxiliary workflows** (`chuglii-supabase/.github/workflows/`):
   - `hf-storage-guard.yml` (daily 10m ubuntu): prunes/squashes the HF backup
     vault the job depends on. Port it and update script path
     `supabase/utils/huggingface-backup.sh` → `infra/supabase/utils/...`.
   - `audit-restore.yml` (on **push**) and `check-line-endings.yml` (on push):
     do NOT port as-is — in the single repo they would fire on every scraper
     checkpoint commit. Skip or restrict triggers/paths.
   - `dump-keys.yml`: manual only; port only if needed.
6. **Secrets/vars to consolidate** (union from the workflow): `CF_TUNNEL_TOKEN`,
   `CF_TUNNEL_DOMAIN` (var or secret), `JWT_SECRET`, `POSTGRES_PASSWORD`,
   `REDIS_PASSWORD`, `REDIS_DASHBOARD_PASSWORD`, `DASHBOARD_PASSWORD`,
   `SUPABASE_API_KEY`, `SUPABASE_SERVICE_ROLE_KEY`, `OPENAI_API_KEY`,
   `SMTP_HOST/PORT/USER/PASS/ADMIN_EMAIL/SENDER_NAME`,
   `GOOGLE_CLIENT_ID/SECRET`, `GITHUB_CLIENT_ID/SECRET`,
   `CLOUDFLARE_BACKUP_TOKEN`, `CF_BACKUP_ACCOUNT_ID`,
   `CF_BACKUP_KV_NAMESPACE_ID`, `HF_TOKEN`, `HF_REPO` (var/secret),
   `DISCORD_BACKUP_WEBHOOK`.
   `permissions: contents: write, actions: write` must stay (release rolling
   backup + cache prune). Also keep `CF_TUNNEL_DOMAIN` repo variable.
7. **Single-instance invariant** — two Supabase stacks must NEVER run against
   the same HF backup/tunnel/DB at once (corruption risk). Keep
   `concurrency: group: supabase-host, cancel-in-progress: false` and do a
   hard cutover: stop/disable old repo workflow and wait for it to finish
   before dispatching the new one.

### D. Scraper job migration blockers (from `chuglii-scraper`)
1. **Code layout** — workflow uses `scraper/...` paths only. Backend repo has
   no `scraper/` directory → copy git-tracked files from
   `chuglii-scraper-repo/scraper/` (275 tracked files total in repo; local
   443 MB is mostly ignored `.venv`/`.cache` — use `git archive`/`ls-files`,
   not a raw folder copy). No path edits needed in the workflow.
2. **Checkpoint commits to main** — auto-sync commits `scraper/categories/**`
   checkpoint/known-id files and pushes to `github.ref_name` (main).
   Consequences in the single repo:
   - Backend `ci.yml` triggers on every push to main → every scraper session
     would run CI. Add `paths-ignore` to `ci.yml` for scraper checkpoint paths
     (or `scraper/**`), or push checkpoints to a separate branch. Note:
     GitHub Actions does not natively honor `[skip ci]`.
   - Branch protection on main must allow the Actions bot to push; if
     protected, use a PAT or allow bypass.
   - `git pull --rebase` can race with normal dev pushes to main; existing
     retry/rebase logic handles most cases, monitor.
   - Any push-triggered workflows ported from supabase/scraper would fire too
     (see C5).
3. **Self-chain & concurrency** — `scrapers-auto-sync.yml` dispatches its own
   successor with `--ref main`, `concurrency: scrapers-auto-sync,
   cancel-in-progress: false`, `guard` job checks duplicate queued runs. All
   works unchanged in the new repo. Its 6h cron stays as watchdog.
4. **Auxiliary scraper workflows** (`fleet-watchdog.yml` every 20m,
   `live-worker.yml` hourly ~50m, `onlyfans-maintenance.yml` every 6h up to
   200m, `sprite-shrink.yml` every 30m up to 25m) all execute scraper code.
   - If old `chuglii-scraper` repo is decommissioned, these break unless
     ported or explicitly disabled.
   - They add concurrency: `live-worker` runs ~83% of the time, maintenance
     overlaps occasionally, sprite-shrink frequently → effective peak adds
     ~3 jobs; verify against the 20 concurrent-job account limit.
   - User asked for "1 scraper job": decide/port only auto-sync + code, OR
     port auxiliaries too for full parity (recommended for parity; they don't
     collide with the 12 long-lived jobs' concurrency groups).
5. **Secrets/vars** — `SUPABASE_URL` (default `https://supabase.chuglii.in`),
   `SUPABASE_SERVICE_ROLE_KEY`, `SUPABASE_ANON_KEY`, `SCRAPER_PROXY_URL`,
   `vars.SCRAPER_ENABLED`. Ensure they match the recorder/supabase repo
   secrets (same Supabase project).

### E. node-watchman must be rewritten for 4 workflows in 1 repo
- Replace repo discovery/`PROCESSOR_NODE_REPOS` with explicit configs:
  - `chuglii-backend` / `secure-rdp.yml` — grace 20m, throttle 8, every-5m poll
  - `chuglii-backend` / `processor.yml` — grace ~5m, throttle 8, every-5m poll
  - `chuglii-backend` / `supabase-host.yml` — grace 30s, maxRunDuration 5.5h,
    throttle 15, fastPoll every minute
  - `chuglii-backend` / `scrapers-auto-sync.yml` — grace 60s, maxRunDuration
    5.5h, throttle 15, fastPoll every minute
- **Key collisions**: `lastDispatchAt`, `lastErrorAt`, dashboard name, metrics
  and healthCheck keys are currently `${owner}/${repo}` — two configs on the
  same repo would share cooldowns/throttles. Make key `${owner}/${repo}/${workflow}`
  and display `repo · workflow`.
- All dispatch bodies `{ref: main, inputs:{triggered_by: "workflow-watchman"}}`
  work for all four workflows.
- `evaluateRepo` per-workflow is already repo-scoped by workflow API endpoint;
  queued-run sweeper/hung-run cancel keep working. Keep old `chuglii-supabase`
  / `chuglii-scraper` / node-* repo configs removed after cutover.

### F. Tooling / ops
- `scripts/fleet-sweep.mjs` actions section derives repos from `node-N` node
  ids → switch to single repo and map node→matrix job name (`rdp (node-N)`,
  `processor (node-N)`), or disable the actions section.
- `scripts/setup-node.ps1`, README "Distributed Shards",
  `docs/PROCESSING_NODE_ARCHITECTURE.md`, `docs/PROCESSOR_NODE_NODE6.md` are
  per-repo/one-processor and must be updated.
- `MINI_ENV` shared by recorder + processor `.env`; sanitize it (no per-node
  `NODE_ID`/`NODE_WEB_URL`, no `PROCESSOR_MODE=true`, no stale
  `CHANNEL_POOL_MODE=isolated`). Workflow env wins over `.env` because
  `loadDotEnv` only fills empty vars.
- Repo visibility/concurrency: 12 long-lived jobs (10 Windows + 2 Ubuntu) plus
  transient `prepare`/`schedule-next`/`guard`/`ci`/aux workflows. GitHub Free
  allows 20 concurrent jobs per ACCOUNT (shared with other repos); Pro 40.
  - Verify `chuglii-backend` is public (standard runners free) — if private,
    Windows minutes are 2x and 10 long Windows jobs will be very expensive.
  - Verify peak concurrent usage incl. ported aux workflows; if near 20, reduce
    processor shards/workers or defer aux workflows.
- Cutover ordering mandatory: old node repos, old supabase repo and old
  scraper repo must all be disabled/stopped before new workflows start
  (same NODE_ID double-record, double Supabase corruption, double scraping).

## 3. Implementation phases

### Phase 0 — Inventory & prerequisites
- Confirm target repo + visibility + account concurrency limit.
- Inventory/copy secrets and vars for all four workflows (union above),
  `MINI_ENV` sanitized, repo vars: `RECORDER_NODES`, `PROCESSOR_NODES`,
  `CHANNEL_POOL_MODE=pooled`, `HF_REPO`/`CF_TUNNEL_DOMAIN` (vars),
  `SCRAPER_ENABLED`.
- Freeze old fleet at a planned time; capture HF backup manifest timestamp /
  verify fresh; optionally copy `live-backup` release asset.
- Decide aux workflow scope (recommended: port `hf-storage-guard`; port scraper
  auxiliaries for parity; skip/restrict supabase push-triggered workflows).

### Phase 1 — Code hardening (Go + scripts)
- `server/db.go` + `coordinator/coordinator.go` detectNodeID: fail fast in
  Actions when NODE_ID empty; repo fallback only for `node-*`; tests.
- `coordinator.Register`: explicit `Role: "recorder"`; disjoint ID validation
  in workflow prepare.
- Pool mode explicit default in recorder workflow + test.
- `parallel-setup.ps1`: Tailscale hostname `github-rdp-$runId-$nodeId`.
- `keep-alive.ps1`: remove self-dispatch/queued-run cancel; leader-only `gh
  run` sweeps; dark-run exits without dispatch; instance_label includes node.
- `uploader/concurrency.go`: scale all processor-used host caps by shard count.
- `processnode` alerts/defaults: use cfg.NodeID; generic processor wording.
- `scripts/prune-caches.sh` (ported copy): lower retention or cache-save off.

### Phase 2 — Workflow changes
- `secure-rdp.yml`: `leader` output + ID validation; `CHANNEL_POOL_MODE`
  default pooled; leader-gated Init self-cancel/artifacts/cache save;
  `schedule-next` job (`needs: [prepare, rdp]`, `if: always()`, dispatch once
  with same `nodes` JSON); unique artifact names; cache key fixes.
- `processor.yml`: default 5 processor IDs; `max-parallel >= 5`; generic
  naming/comments; per-node cache keys & budget; dispatch retry; keep
  one-time `schedule-next`.
- Port `supabase-host.yml` to `infra/supabase`: patch `SUPABASE_DIR`,
  `BACKUP_FILE`, pgdata cache paths, `.session-stop` ref master→main; add
  gitignore rules; verify every step's cwd; copy tracked stack files; port
  `hf-storage-guard.yml` (path update); adjust/port supabase aux decisions.
- Port `scrapers-auto-sync.yml`: copy tracked `scraper/` tree unchanged;
  ensure `paths-ignore` in backend `ci.yml` for checkpoint commits; branch
  protection check; port scraper aux workflows if chosen (or disable).
- Ensure unique concurrency groups: `secure-rdp`, `processor-node`,
  `supabase-host`, `scrapers-auto-sync`, `ci-*`, aux names (no collisions).

### Phase 3 — Watchman + tooling
- Rewrite `workers/node-watchman`: 4 explicit configs on single repo; keys
  include workflow; branch main; remove repo discovery/PROCESSOR_NODE_REPOS;
  dashboard/metrics labels; keep service repos configs for other services.
- Update `fleet-sweep.mjs`, README/docs, deprecate `setup-node.ps1`.

### Phase 4 — Cutover (order matters)
1. Disable old per-repo node workflows (cancel sessions, verify nodes offline
   / assignments released) — never overlap same NODE_IDs.
2. Stop old `chuglii-scraper` workflows (let/force checkpoint save; verify
   Supabase cursors/checkpoints; disable its 5 workflows).
3. Stop old `chuglii-supabase` workflow cleanly (wait for final snapshot/cache
   save; verify HF manifest newest). Do not start new supabase until old is
   fully finished.
4. Deploy updated node-watchman (or leave old paused) after new workflows
   exist with vars/secrets.
5. Canary:
   - recorder `-f nodes='["node-1"]'` → verify pooled, assignments, tailscale,
     tunnel, artifacts, cache save, logs; then processor `-f nodes='["node-6"]'`
     → verify role processor, queue claim/complete, controller skip.
   - supabase manually once → verify HF restore integrity, public tunnel,
     studio/API health, no cache quota blowout.
   - scraper manually once → verify scraper code runs, checkpoint commit is
     pushed, ci paths-ignore works, self-chain dispatch confirmed.
6. Full scale: dispatch full defaults (5 recorders, 5 processors) + supabase +
   scraper; verify:
   - 5 recorder rows online + 5 processor rows online; controller equal split
     across 5 recorders; zero assignments on processors; heartbeats/loads.
   - processor queue shares across 5 shards, only leader maintenance, host
     concurrency/429 normal, cache usage < 10 GB.
   - single next-run chain per workflow; watchman sees 4 workflows; no duplicate
     runs; concurrency peak under account limit.
   - supabase state persists across a session boundary (HF restore works);
     scraper chain continues and checkpoints persist.
7. Monitor 1-2 sessions; then decommission old repos/workflows (archive).

### Phase 5 — Rollback
- Keep old repos disabled-but-intact for one session window. To roll back:
  cancel new workflows, re-enable one old recorder/processor workflow + old
  supabase/scraper repo. Supabase state is in shared HF vault (new sessions
  write latest HF state), so old workflow restores newest HF on start. Never
  run old and new supabase simultaneously. DB schema unchanged.

## 4. Edge-case matrix (consolidated)

| Problem | Handling |
|---|---|
| NODE_ID missing/collides across matrix | prepare validation + Go fail-fast in Actions; repo fallback only `node-*` |
| Single repo auto-detected isolated | explicit `CHANNEL_POOL_MODE=pooled` default |
| Recorder/processor ID overlap or stale role | validated disjoint lists; Register writes role=recorder; processor upsert writes role=processor |
| Tailscale hostname collision | hostname includes run id + sanitized node id |
| 5x self-dispatch / queued run cancelled | single schedule-next job; remove per-job dispatch & queued cancel; leader-only API sweeps |
| Processor shard 5 starved (`max-parallel:4`) | set max-parallel >= 5 |
| Initial self-cancel kills batch | leader-gated; workflow concurrency prevents overlapping same-workflow runs |
| Cache key races + 10GB shared repo quota | leader-only shared cache saves/per-node keys; small budget; supabase retention lowered/disabled; monitor |
| `tunnel-url` artifact collision | `tunnel-url-${{ matrix.node }}` |
| Playback/image host 5x concurrency | scale all host semaphores by shard count; tune workers; watch 429s |
| Partial matrix job failure | fail-fast false; keep-alive restarts DVR; controller reclaims after 20m grace; watchman restarts batch if dead; node idle until next batch (accepted) |
| Dark runner | bailout exits job without dispatch; channels rebalance; schedule-next chains |
| Early-finish batch idle (stagger) | accepted; optional later per-node-run design |
| Account concurrency 20 (Free, account-wide) | verify peak incl. aux + other repos; disable old repos; reduce shards/aux if needed |
| Private repo Windows minutes 2x | verify repo visibility; likely must be public (free standard runners) |
| Supabase DB corruption from 2 instances | single concurrency group + strict cutover; never overlap old/new |
| Supabase state lost on repo move (empty cache/release) | HF backup primary; verify HF_TOKEN/HF_REPO + fresh manifest; optional copy live-backup release asset |
| Supabase cache evicts other caches | cap/disable supabase Actions cache; prune-caches prefix-safe |
| Supabase `.session-stop` hardcoded `master` | update to main/$GITHUB_REF_NAME |
| Supabase stack vs backend `supabase/` directory | relocate to `infra/supabase/`, patch env + cache paths, audit cwd; add gitignore for runtime/secrets |
| Supabase aux push-triggered workflows | don't port audit-restore/line-endings (would fire on scraper checkpoint pushes); port hf-storage-guard with path fix |
| Scraper 443MB local tree | copy git-tracked files only (`git archive`/`ls-files`), not `.venv/.cache` |
| Scraper checkpoint commits trigger CI/pushes | `paths-ignore` in ci.yml or separate branch; branch protection allows bot push; rebase retries |
| Scraper aux workflows left behind | port or explicitly disable; adds concurrency (live-worker ~continuous) |
| Watchman shared repo config keys collide | key = owner/repo/workflow; label repo·workflow; branch main; remove discovery/PROCESSOR_NODE_REPOS |
| Old repos running with same IDs/code | hard cutover: disable old node repos, old scraper, old supabase first |
| Tooling assumes node repos | update fleet-sweep.mjs/docs; deprecate setup-node.ps1 |
| MINI_ENV conflicting keys | sanitize; workflow env overrides; loadDotEnv only fills empty |
| node-6 hardcoded strings | use cfg.NodeID / generic names |

## 5. Verification checklist before "done"

- `go test ./...` + new tests (detectNodeID, pool mode, Register role,
  uploader shard scaling).
- `actionlint` (or YAML parse) on all ported/edited workflows.
- Canary 1 recorder + 1 processor + supabase + scraper:
  - identities/roles/heartbeats correct; uploader concurrency sane;
  - supabase HF restore verified + public endpoint healthy;
  - scraper run completes, checkpoint push works, ci not triggered by it.
- Full 5+5+1+1: DB nodes/assignment split/queue claims/cache usage/artifact
  uniqueness/concurrency peak/next-run chaining all verified.
- One session boundary test for every self-chaining workflow.
- Rollback dry-run understanding (old repos disabled intact; never dual
  supabase).

## 6. Recommended defaults
- Recorders: `node-1..node-5`; Processors: `node-6..node-10`.
- `RECORDER_NODES='["node-1".."node-5"]'`,
  `PROCESSOR_NODES='["node-6".."node-10"]'`, `CHANNEL_POOL_MODE=pooled`.
- Supabase: single job, workflow concurrency `supabase-host`, branch `main`,
  stack at `infra/supabase/`, HF backup primary.
- Scraper: single auto-sync job (+guard), code at `scraper/`, branch `main`,
  aux workflows ported if parity required.
- Node-watchman: 4 configs on `chuglii-backend`; workflow-scoped keys.
