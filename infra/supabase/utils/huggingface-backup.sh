#!/usr/bin/env bash
# =============================================================================
# huggingface-backup.sh — storage-bounded Supabase backup on Hugging Face
# =============================================================================
# Stores ONLY what is needed, with atomic single-commit pushes and automatic
# history squashing so Git/LFS/Xet history can never fill the free-tier vault:
#   - latest/supabase-state.tar.zst            (authoritative, overwritten)
#   - latest/manifest.json                     (sha256 + metadata)
#   - daily/supabase-state-YYYY-MM-DD.tar.zst  (1/day UTC, capped by HF_MAX_DAILY)
#
# Config (read from supabase/.env, ../.env, or environment):
#   HF_TOKEN             - Hugging Face token with Write access
#   HF_REPO              - Private dataset repo (e.g. "user/supabase-backup")
#   HF_RETENTION_DAYS    - Max age in days for daily snapshots (default: 2)
#   HF_MAX_DAILY         - Max daily snapshots kept regardless of age (default: 2)
#   HF_SQUASH_AT_COMMITS - Auto-squash main history at this commit count (default: 6)
#   HF_MAX_STORAGE_GB    - Trigger prune + squash when usedStorage >= N GB (default: 3)
#   HF_WARN_ARCHIVE_MB   - Print loud warning when archive >= N MB (default: 400)
#   HF_MAX_ARCHIVE_MB    - Refuse runaway bloat >= N MB unless HF_ALLOW_LARGE=1 (default: 1024)
#
# Usage:
#   huggingface-backup.sh push <file>        # atomic commit: latest + daily + prune + auto-squash
#   huggingface-backup.sh restore <outfile>  # download + tar-check + fail-closed SHA-256 verify
#   huggingface-backup.sh list               # show files, main size, usedStorage, commit count
#   huggingface-backup.sh prune [--squash]   # remove legacy/expired files (+ optional/auto squash)
# =============================================================================
set -uo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CF_ENV="$BASE_DIR/.env"
ROOT_ENV="$BASE_DIR/../.env"
QUOTA_MARKER="$BASE_DIR/.hf-storage-full"

HF_TOKEN="${HF_TOKEN:-}"
HF_REPO="${HF_REPO:-}"
HF_RETENTION_DAYS="${HF_RETENTION_DAYS:-}"
HF_MAX_DAILY="${HF_MAX_DAILY:-}"
HF_SQUASH_AT_COMMITS="${HF_SQUASH_AT_COMMITS:-}"
HF_MAX_STORAGE_GB="${HF_MAX_STORAGE_GB:-}"
HF_WARN_ARCHIVE_MB="${HF_WARN_ARCHIVE_MB:-}"
HF_MAX_ARCHIVE_MB="${HF_MAX_ARCHIVE_MB:-}"

load_cfg() {
  local env_file
  for env_file in "$CF_ENV" "$ROOT_ENV"; do
    [ -f "$env_file" ] || continue
    [ -n "$HF_TOKEN" ] || HF_TOKEN="$(grep -E '^HF_TOKEN=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_REPO" ] || HF_REPO="$(grep -E '^HF_REPO=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_RETENTION_DAYS" ] || HF_RETENTION_DAYS="$(grep -E '^HF_RETENTION_DAYS=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_MAX_DAILY" ] || HF_MAX_DAILY="$(grep -E '^HF_MAX_DAILY=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_SQUASH_AT_COMMITS" ] || HF_SQUASH_AT_COMMITS="$(grep -E '^HF_SQUASH_AT_COMMITS=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_MAX_STORAGE_GB" ] || HF_MAX_STORAGE_GB="$(grep -E '^HF_MAX_STORAGE_GB=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_WARN_ARCHIVE_MB" ] || HF_WARN_ARCHIVE_MB="$(grep -E '^HF_WARN_ARCHIVE_MB=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
    [ -n "$HF_MAX_ARCHIVE_MB" ] || HF_MAX_ARCHIVE_MB="$(grep -E '^HF_MAX_ARCHIVE_MB=' "$env_file" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '\r')"
  done
  HF_RETENTION_DAYS="${HF_RETENTION_DAYS:-2}"
  HF_MAX_DAILY="${HF_MAX_DAILY:-2}"
  HF_SQUASH_AT_COMMITS="${HF_SQUASH_AT_COMMITS:-6}"
  HF_MAX_STORAGE_GB="${HF_MAX_STORAGE_GB:-3}"
  HF_WARN_ARCHIVE_MB="${HF_WARN_ARCHIVE_MB:-400}"
  HF_MAX_ARCHIVE_MB="${HF_MAX_ARCHIVE_MB:-1024}"
  export HF_TOKEN HF_REPO HF_RETENTION_DAYS HF_MAX_DAILY HF_SQUASH_AT_COMMITS HF_MAX_STORAGE_GB HF_WARN_ARCHIVE_MB HF_MAX_ARCHIVE_MB QUOTA_MARKER
}

cfg_ok() {
  [ -n "$HF_TOKEN" ] && [ -n "$HF_REPO" ]
}

ensure_hf_hub() {
  if ! python3 -c "import huggingface_hub" >/dev/null 2>&1; then
    echo "  installing huggingface_hub..."
    python3 -m pip install -q --upgrade --break-system-packages huggingface_hub >/dev/null 2>&1 || \
    python3 -m pip install -q --upgrade huggingface_hub >/dev/null 2>&1 || {
      echo "  ERROR: failed to install huggingface_hub" >&2
      return 1
    }
  fi
  return 0
}

# ---------------------------------------------------------------------------
cmd_push() {
  local file="${1:-}"
  load_cfg
  if ! cfg_ok; then
    echo "  Hugging Face backup SKIPPED — HF_TOKEN / HF_REPO not configured"
    return 0
  fi
  if [ -s "$QUOTA_MARKER" ]; then
    return 0
  fi
  [ -n "$file" ] || { echo "  usage: huggingface-backup.sh push <file>"; return 1; }
  [ -s "$file" ] || { echo "  nothing to push ($file missing/empty)"; return 0; }

  if ! tar -tf "$file" >/dev/null 2>&1; then
    echo "  ERROR: refusing to upload an invalid state archive: $file" >&2
    return 1
  fi

  ensure_hf_hub || return 1

  echo "  pushing atomic backup to Hugging Face Private Dataset ($HF_REPO)..."
  python3 -c '
import datetime, hashlib, json, os, re, sys, time
from huggingface_hub import CommitOperationAdd, CommitOperationDelete, HfApi, hf_hub_download

token = os.environ["HF_TOKEN"]
repo_id = os.environ["HF_REPO"]
quota_marker = os.environ["QUOTA_MARKER"]
file_path = sys.argv[1]
retention_days = max(1, int(os.environ.get("HF_RETENTION_DAYS", "2")))
max_daily = max(1, int(os.environ.get("HF_MAX_DAILY", "2")))
squash_at = max(2, int(os.environ.get("HF_SQUASH_AT_COMMITS", "6")))
max_storage_bytes = max(1.0, float(os.environ.get("HF_MAX_STORAGE_GB", "3"))) * (1024 ** 3)
warn_archive_mb = max(50.0, float(os.environ.get("HF_WARN_ARCHIVE_MB", "400")))
max_archive_mb = max(warn_archive_mb, float(os.environ.get("HF_MAX_ARCHIVE_MB", "1024")))
allow_large = os.environ.get("HF_ALLOW_LARGE", "0") == "1"

api = HfApi(token=token)


def _err_details(e):
    parts = [repr(e)]
    resp = getattr(e, "response", None)
    if resp is not None:
        try:
            parts.append(f"HTTP {resp.status_code}")
            if resp.text:
                parts.append(f"body: {resp.text[:1500]}")
        except Exception:
            pass
    return " | ".join(parts)


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _used_storage():
    try:
        info = api.dataset_info(repo_id=repo_id, expand=["usedStorage"])
        val = getattr(info, "used_storage", None)
        if val is None:
            info = api.dataset_info(repo_id=repo_id)
            val = getattr(info, "used_storage", None)
        return int(val or 0)
    except Exception:
        return 0


def _commit_count(limit=50):
    try:
        return len(list(api.list_repo_commits(repo_id=repo_id, repo_type="dataset")))
    except Exception:
        return 0


def _try_squash(reason):
    try:
        print(f"  squashing HF history ({reason})...")
        api.super_squash_history(
            repo_id=repo_id,
            repo_type="dataset",
            branch="main",
            commit_message=f"Squash backup history ({reason})",
        )
        print("  HF history squashed to 1 commit")
        return True
    except Exception as e:
        print(f"  WARNING: HF super_squash_history failed: {_err_details(e)}", file=sys.stderr)
        return False


def _compute_deletes(existing_files, keeping_daily_path):
    deletes = set()
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    cutoff_date = (now_dt - datetime.timedelta(days=retention_days - 1)).date()

    # Legacy pre-zstd archive in latest/ is never overwritten and wastes ~549 MB.
    if "latest/supabase-state.tar.gz" in existing_files:
        deletes.add("latest/supabase-state.tar.gz")

    # Legacy 30-min history/ copies are superseded by daily/ snapshots.
    for f in existing_files:
        if f.startswith("history/supabase-state-") and (f.endswith(".tar.zst") or f.endswith(".tar.gz")):
            deletes.add(f)

    # Prune daily snapshots by age and count cap, counting the snapshot we keep/add now.
    daily_parsed = []
    daily_set = {f for f in existing_files if f.startswith("daily/supabase-state-") and f.endswith(".tar.zst")}
    if keeping_daily_path:
        daily_set.add(keeping_daily_path)
    for f in daily_set:
        m = re.search(r"daily/supabase-state-(\d{4}-\d{2}-\d{2})\.tar\.zst$", f)
        if m:
            try:
                d = datetime.date.fromisoformat(m.group(1))
                daily_parsed.append((d, f))
            except Exception:
                pass
    daily_parsed.sort(key=lambda x: x[0])

    if len(daily_parsed) > 1:
        protected = daily_parsed[-1][1]
        for d, f in daily_parsed[:-1]:
            if d < cutoff_date:
                deletes.add(f)
        kept = [f for _, f in daily_parsed if f not in deletes]
        if len(kept) > max_daily:
            for f in kept[:-max_daily]:
                if f != protected:
                    deletes.add(f)

    # Only emit deletes for paths that currently exist in the repo.
    return sorted(f for f in deletes if f in existing_files)


# 1. Ensure private dataset repository exists
try:
    api.create_repo(repo_id=repo_id, repo_type="dataset", private=True, exist_ok=True)
except Exception as e:
    print(f"  ERROR creating/accessing Hugging Face repo {repo_id}: {_err_details(e)}", file=sys.stderr)
    sys.exit(1)

# 2. Pre-check storage ceiling before uploading (squash old history first if over cap)
used = _used_storage()
commits_before = _commit_count()
if used >= max_storage_bytes and commits_before > 1:
    print(f"  WARNING: HF usedStorage {used / (1024**3):.2f} GiB >= cap {max_storage_bytes / (1024**3):.1f} GiB")
    _try_squash(f"usedStorage {used / (1024**3):.2f} GiB >= {max_storage_bytes / (1024**3):.1f} GiB")

# 3. Inspect current repo files
try:
    existing_files = set(api.list_repo_files(repo_id=repo_id, repo_type="dataset"))
except Exception as e:
    print(f"  WARNING: list_repo_files failed ({e}); skipping inline prune", file=sys.stderr)
    existing_files = set()

now_dt = datetime.datetime.now(datetime.timezone.utc)
today_str = now_dt.strftime("%Y-%m-%d")
daily_path = f"daily/supabase-state-{today_str}.tar.zst"
add_daily = daily_path not in existing_files

file_size = os.path.getsize(file_path)
size_mb = file_size / (1024 * 1024)
if size_mb >= max_archive_mb and not allow_large:
    print(f"  ERROR: archive is {size_mb:.1f} MB (>= HF_MAX_ARCHIVE_MB={max_archive_mb:.0f} MB) — refusing upload to prevent storage bloat! Set HF_ALLOW_LARGE=1 only if growth is intentional.", file=sys.stderr)
    sys.exit(1)
if size_mb >= warn_archive_mb:
    print(f"  WARNING: archive is {size_mb:.1f} MB (>= HF_WARN_ARCHIVE_MB={warn_archive_mb:.0f} MB) — check DB table growth", file=sys.stderr)

sha = _sha256_file(file_path)
to_delete = _compute_deletes(existing_files, daily_path)

# Remote SHA dedup: even on a fresh runner with no local marker, skip creating
# a commit or uploading bytes when HF latest/manifest.json already holds this exact SHA.
if "latest/manifest.json" in existing_files and not add_daily and not to_delete and os.environ.get("HF_FORCE_SAME_SHA", "0") != "1":
    try:
        mpath = hf_hub_download(repo_id=repo_id, filename="latest/manifest.json", repo_type="dataset", token=token, force_download=True)
        remote_sha = (json.load(open(mpath)).get("sha256") or "").strip()
        if remote_sha and remote_sha == sha:
            print(f"  Hugging Face already has identical archive (SHA: {sha[:16]}...) — skipping commit")
            sys.exit(0)
    except Exception:
        pass

manifest = {
    "version": 1,
    "timestamp": int(now_dt.timestamp()),
    "date": now_dt.isoformat(),
    "size": file_size,
    "sha256": sha,
    "file": os.path.basename(file_path),
    "daily": daily_path if add_daily else None,
}
manifest_bytes = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")

ops = [
    CommitOperationAdd(path_in_repo="latest/supabase-state.tar.zst", path_or_fileobj=file_path),
    CommitOperationAdd(path_in_repo="latest/manifest.json", path_or_fileobj=manifest_bytes),
]
if add_daily:
    ops.append(CommitOperationAdd(path_in_repo=daily_path, path_or_fileobj=file_path))

for p in to_delete:
    ops.append(CommitOperationDelete(path_in_repo=p))

ts_label = now_dt.strftime("%Y-%m-%d %H:%M UTC")
msg_parts = [f"Backup {ts_label} ({size_mb:.1f} MB)"]
if add_daily:
    msg_parts.append(f"+{daily_path}")
if to_delete:
    msg_parts.append(f"-{len(to_delete)} pruned")
commit_msg = " | ".join(msg_parts)

print(f"  atomic commit: latest ({size_mb:.1f} MB)" + (f" + {daily_path}" if add_daily else "") + (f" - {len(to_delete)} old file(s)" if to_delete else ""))

# 4. Upload in ONE atomic commit with retry + emergency squash on quota error
squashed_on_quota = False
last_err = None
ok = False
for attempt in range(1, 5):
    try:
        api.create_commit(
            repo_id=repo_id,
            repo_type="dataset",
            operations=ops,
            commit_message=commit_msg,
        )
        ok = True
        break
    except Exception as e:
        last_err = e
        err_text = (repr(e) + " " + str(e)).lower()
        if ("storage limit" in err_text or "private storage" in err_text):
            if not squashed_on_quota and _try_squash("emergency quota recovery"):
                squashed_on_quota = True
                continue
            print("  Hugging Face private storage quota exhausted — disabling HF backup for this session.", file=sys.stderr)
            os.makedirs(os.path.dirname(quota_marker), exist_ok=True)
            with open(quota_marker, "w") as mf:
                mf.write("quota exhausted at " + datetime.datetime.now(datetime.timezone.utc).isoformat() + "\n")
            sys.exit(1)
        if attempt < 4:
            wait = 2 ** (2 * attempt - 1)  # 2s, 8s, 32s
            print(f"  WARNING: atomic commit attempt {attempt}/4 failed: {_err_details(e)}; retrying in {wait}s...", file=sys.stderr)
            time.sleep(wait)

if not ok:
    print(f"  ERROR committing backup to Hugging Face after 4 attempts: {_err_details(last_err)}", file=sys.stderr)
    sys.exit(1)

# 5. Auto-squash if commit history reached threshold (keeps LFS/Xet storage flat)
commits_now = _commit_count()
if commits_now > 1 and (commits_now >= squash_at or used >= max_storage_bytes):
    _try_squash(f"{commits_now} commits, usedStorage={used / (1024**3):.2f} GiB")

print(f"  Hugging Face atomic backup complete (SHA: {sha[:16]}..., commits={commits_now}, deleted={len(to_delete)})")
' "$file" || return 1

  return 0
}

# ---------------------------------------------------------------------------
cmd_restore() {
  local outfile="${1:-./supabase-state.tar.zst}"
  load_cfg
  if ! cfg_ok; then
    echo "  ERROR: HF_TOKEN / HF_REPO not configured" >&2
    return 1
  fi
  ensure_hf_hub || return 1

  local outdir
  outdir="$(dirname "$outfile")"
  mkdir -p "$outdir"

  echo "  downloading latest state from Hugging Face ($HF_REPO)..."
  python3 -c '
import os, shutil, sys
from huggingface_hub import hf_hub_download

token = os.environ["HF_TOKEN"]
repo_id = os.environ["HF_REPO"]
out_file = sys.argv[1]

try:
    downloaded = hf_hub_download(
        repo_id=repo_id,
        filename="latest/supabase-state.tar.zst",
        repo_type="dataset",
        token=token,
    )
except Exception:
    downloaded = hf_hub_download(
        repo_id=repo_id,
        filename="latest/supabase-state.tar.gz",
        repo_type="dataset",
        token=token,
    )

shutil.copyfile(downloaded, out_file)
print(f"  Downloaded {out_file} ({os.path.getsize(out_file)} bytes)")
' "$outfile" || {
    echo "  ERROR: failed to download backup from Hugging Face" >&2
    return 1
  }

  if ! tar -tf "$outfile" >/dev/null 2>&1; then
    echo "  ERROR: downloaded Hugging Face archive is corrupt" >&2
    rm -f "$outfile"
    return 1
  fi

  # Fail-closed SHA-256 verification against latest/manifest.json.
  if ! python3 -c '
import hashlib, json, os, sys
from huggingface_hub import hf_hub_download
try:
    mpath = hf_hub_download(
        repo_id=os.environ["HF_REPO"],
        filename="latest/manifest.json",
        repo_type="dataset",
        token=os.environ["HF_TOKEN"],
    )
    expected = (json.load(open(mpath)).get("sha256") or "").strip()
except Exception as e:
    print(f"  ERROR: manifest unavailable ({e}); refusing unverified restore", file=sys.stderr)
    sys.exit(1)
if not expected:
    print("  ERROR: manifest carries no sha256; refusing unverified restore", file=sys.stderr)
    sys.exit(1)
h = hashlib.sha256()
with open(sys.argv[1], "rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
        h.update(chunk)
actual = h.hexdigest()
if actual != expected:
    print(f"  ERROR: sha256 mismatch (expected {expected[:16]}..., got {actual[:16]}...), archive discarded", file=sys.stderr)
    sys.exit(1)
print(f"  manifest sha256 verified ({actual[:16]}...)")
' "$outfile"; then
    rm -f "$outfile"
    return 1
  fi
  echo "  Hugging Face state archive restored and verified"
  return 0
}

# ---------------------------------------------------------------------------
cmd_prune() {
  local force_squash=0
  if [ "${1:-}" = "--squash" ]; then
    force_squash=1
  fi
  load_cfg
  if ! cfg_ok; then return 0; fi
  ensure_hf_hub || return 0

  python3 -c '
import datetime, os, re, sys
from huggingface_hub import CommitOperationDelete, HfApi

token = os.environ["HF_TOKEN"]
repo_id = os.environ["HF_REPO"]
retention_days = max(1, int(os.environ.get("HF_RETENTION_DAYS", "2")))
max_daily = max(1, int(os.environ.get("HF_MAX_DAILY", "2")))
squash_at = max(2, int(os.environ.get("HF_SQUASH_AT_COMMITS", "6")))
max_storage_bytes = max(1.0, float(os.environ.get("HF_MAX_STORAGE_GB", "3"))) * (1024 ** 3)
force_squash = sys.argv[1] == "1"

api = HfApi(token=token)
try:
    files = set(api.list_repo_files(repo_id=repo_id, repo_type="dataset"))
except Exception as e:
    print(f"  WARNING: Hugging Face pruning list failed: {e}", file=sys.stderr)
    sys.exit(0)

has_latest_zst = "latest/supabase-state.tar.zst" in files
to_delete = set()

if has_latest_zst and "latest/supabase-state.tar.gz" in files:
    to_delete.add("latest/supabase-state.tar.gz")

daily_parsed = []
for f in files:
    m = re.search(r"daily/supabase-state-(\d{4}-\d{2}-\d{2})\.tar\.zst$", f)
    if m:
        try:
            daily_parsed.append((datetime.date.fromisoformat(m.group(1)), f))
        except Exception:
            pass
daily_parsed.sort(key=lambda x: x[0])

# Legacy history/ files: delete all once latest.tar.zst or daily/ exists;
# otherwise keep the newest one as safety net.
hist_files = sorted(f for f in files if f.startswith("history/supabase-state-") and (f.endswith(".tar.zst") or f.endswith(".tar.gz")))
if hist_files:
    if has_latest_zst or daily_parsed:
        to_delete.update(hist_files)
    else:
        to_delete.update(hist_files[:-1])

cutoff_date = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=retention_days - 1)).date()
if len(daily_parsed) > 1:
    protected = daily_parsed[-1][1]
    for d, f in daily_parsed[:-1]:
        if d < cutoff_date:
            to_delete.add(f)
    kept = [f for _, f in daily_parsed if f not in to_delete]
    if len(kept) > max_daily:
        for f in kept[:-max_daily]:
            if f != protected:
                to_delete.add(f)

to_delete = sorted(f for f in to_delete if f in files)
if to_delete:
    print(f"  pruning {len(to_delete)} obsolete backup(s) from Hugging Face in 1 commit...")
    ops = [CommitOperationDelete(path_in_repo=p) for p in to_delete]
    api.create_commit(
        repo_id=repo_id,
        repo_type="dataset",
        operations=ops,
        commit_message=f"Prune {len(to_delete)} obsolete backup(s)",
    )
    for p in to_delete:
        print(f"    - deleted {p}")
else:
    print(f"  Hugging Face retention healthy ({len(daily_parsed)} daily, {len(hist_files)} legacy history)")

expected_exact = {".gitattributes", "latest/supabase-state.tar.zst", "latest/manifest.json"}
unexpected = sorted(
    f for f in (files - set(to_delete))
    if f not in expected_exact and not re.match(r"^daily/supabase-state-\d{4}-\d{2}-\d{2}\.tar\.zst$", f)
)
if unexpected:
    print(f"  WARNING: unexpected file(s) present in HF repo: {unexpected}", file=sys.stderr)

try:
    used = int(getattr(api.dataset_info(repo_id=repo_id), "used_storage", None) or 0)
except Exception:
    used = 0
try:
    commit_count = len(list(api.list_repo_commits(repo_id=repo_id, repo_type="dataset")))
except Exception:
    commit_count = 0

if force_squash or (commit_count > 1 and (commit_count >= squash_at or used >= max_storage_bytes)):
    reason = "manual" if force_squash else f"commits={commit_count}, usedStorage={used / (1024**3):.2f} GiB"
    print(f"  squashing HF history ({reason})...")
    api.super_squash_history(
        repo_id=repo_id,
        repo_type="dataset",
        branch="main",
        commit_message=f"Squash backup history ({reason})",
    )
    print("  HF history squashed to 1 commit")
elif used >= max_storage_bytes and commit_count <= 1:
    print(f"  INFO: history already squashed (1 commit); HF GC pending for usedStorage={used / (1024**3):.2f} GiB")
' "$force_squash" || true
}

# ---------------------------------------------------------------------------
cmd_list() {
  load_cfg
  if ! cfg_ok; then
    echo "  Hugging Face not configured (set HF_TOKEN & HF_REPO)"
    return 0
  fi
  ensure_hf_hub || return 1
  python3 -c '
import os
from huggingface_hub import HfApi
token = os.environ["HF_TOKEN"]
repo_id = os.environ["HF_REPO"]
api = HfApi(token=token)
try:
    info = api.dataset_info(repo_id=repo_id)
    used = int(getattr(info, "used_storage", None) or 0)
    commits = len(list(api.list_repo_commits(repo_id=repo_id, repo_type="dataset")))
    entries = list(api.list_repo_tree(repo_id=repo_id, repo_type="dataset", recursive=True))
    files = [e for e in entries if getattr(e, "size", None) is not None]
    main_bytes = sum(e.size for e in files)
    print(f"  Repo: {repo_id}")
    print(f"  usedStorage: {used / (1024**3):.3f} GiB ({used / 1e9:.3f} GB) | main tree: {main_bytes / (1024**2):.2f} MB | commits: {commits}")
    for e in sorted(files, key=lambda x: x.path):
        print(f"    {e.size / (1024**2):8.2f} MB  {e.path}")
except Exception as e:
    print(f"  ERROR: {e}")
'
}

# ---------------------------------------------------------------------------
case "${1:-}" in
  push)    shift; cmd_push "$@" ;;
  restore) shift; cmd_restore "$@" ;;
  prune)   shift; cmd_prune "$@" ;;
  list)    cmd_list ;;
  *) echo "usage: huggingface-backup.sh {push <file> | restore <outfile> | prune [--squash] | list}"; exit 1 ;;
esac
