"""
sprite_shrink.py — re-host cam sprite sheets at a smaller size, for free.

The DVR node fleet uploads 2560x1440 4x4 sprite sheets (~250-390 KB JPEG) to
pixhost. They are only ever displayed as a hover preview on a ~300 px card,
and the SPA itself asks the media proxy for a 1920 px variant (SPRITE_WIDTH).
Cloudflare Image Transformations used to do that resize at the edge, but the
free quota is structurally exhausted (24k+ unique thumbnails/catalog), and
in-Worker wasm resize exceeds the 10 ms CPU budget.

So this job re-encodes each sprite ONCE to 1920 px (~120-190 KB, qscale:v 5 —
the same quality the scraper's own storyboard pipeline uses), uploads it to
pixhost's anonymous API (exactly the endpoint the Go DVR uploader uses — no
key needed), and points `recordings.sprite_url` at the small variant while
keeping the original in `sprite_mirrors` as a fallback.

Processed marker: the job only picks rows whose sprite_url still matches the
DVR naming (`*-mp4-sprite.jpg` on img*.pixhost.to). Re-uploaded variants get
generated filenames (`sprite_s_<id>.jpg`), so they are never re-picked.

Cadence: every 30 minutes via .github/workflows/sprite-shrink.yml; each run
processes a few newest (the daily flood) and a few oldest (slow backfill).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

SUPABASE_URL = (os.environ.get("SUPABASE_URL") or "https://supabase.chuglii.in").rstrip("/")
SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_ANON_KEY") or ""

NEWEST_PER_RUN = 8      # the daily flood: keep up with ingest
OLDEST_PER_RUN = 8      # slow backfill of the existing catalog
# The DVR ingester re-upserts fresh rows for a while after upload and its
# writes CLOBBER sprite_url/sprite_mirrors — measured: a rewrite applied at
# T+40min was reverted before T+48min. Only touch rows older than this so the
# ingester is done with them; the unprocessed marker re-picks any that slip
# through anyway (self-healing).
MIN_AGE_HOURS = float(os.environ.get("SPRITE_SHRINK_MIN_AGE_HOURS", "4"))
TARGET_WIDTH = 1600     # tiles 400px, displayed animated at ~300px cards
MIN_SOURCE_WIDTH = 1400 # narrower originals have nothing to gain
FFMPEG_QSCALE = "7"     # soft video frames in motion — quality loss invisible
UPLOAD_PAUSE_S = 2.0
DOWNLOAD_TIMEOUT = 90
MAX_SPRITE_BYTES = 8 * 1024 * 1024

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

REST = f"{SUPABASE_URL}/rest/v1/recordings"


def rest_headers() -> Dict[str, str]:
    return {
        "apikey": SERVICE_KEY,
        "Authorization": f"Bearer {SERVICE_KEY}",
        "Content-Type": "application/json",
    }


def fetch_batch(order: str, limit: int) -> List[Dict[str, Any]]:
    """Rows whose sprite is still the DVR-original pixhost upload.
    The newest pass skips rows younger than MIN_AGE_HOURS: the ingester still
    owns those and would clobber the rewrite."""
    params = {
        "select": "id,sprite_url,sprite_mirrors",
        "sprite_url": "like.*-mp4-sprite.jpg",
        "order": f"created_at.{order}",
        "limit": str(limit),
    }
    if order == "desc" and MIN_AGE_HOURS > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(hours=MIN_AGE_HOURS)
        params["created_at"] = f"lt.{cutoff.isoformat()}"
    r = httpx.get(REST, params=params, headers=rest_headers(), timeout=30)
    r.raise_for_status()
    return r.json()


def is_unprocessed_original(url: str) -> bool:
    if not url:
        return False
    return ("pixhost.to" in url) and url.rstrip().lower().endswith("-mp4-sprite.jpg")


def download_sprite(url: str, dest: Path) -> bool:
    try:
        with httpx.stream("GET", url, headers={"User-Agent": UA}, timeout=DOWNLOAD_TIMEOUT, follow_redirects=True) as r:
            if r.status_code != 200:
                print(f"  download {r.status_code}: {url[:90]}")
                return False
            written = 0
            with open(dest, "wb") as f:
                for chunk in r.iter_bytes(65536):
                    written += len(chunk)
                    if written > MAX_SPRITE_BYTES:
                        print("  sprite too large, skipping")
                        return False
                    f.write(chunk)
        return written > 50_000
    except Exception as e:
        print(f"  download error: {e}")
        return False


def probe_width(path: Path) -> Optional[int]:
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=width", "-of", "csv=p=0", str(path)],
            capture_output=True, text=True, timeout=30,
        )
        return int(r.stdout.strip().splitlines()[0])
    except Exception:
        return None


def shrink(src: Path, dest: Path) -> bool:
    try:
        r = subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", str(src),
             "-vf", f"scale={TARGET_WIDTH}:-2", "-q:v", FFMPEG_QSCALE, str(dest)],
            capture_output=True, text=True, timeout=120,
        )
        if r.returncode != 0:
            print(f"  ffmpeg failed: {r.stderr[:200]}")
            return False
        return dest.exists() and dest.stat().st_size > 20_000
    except Exception as e:
        print(f"  ffmpeg error: {e}")
        return False


def pixhost_upload(path: Path) -> Optional[str]:
    """Anonymous upload via the same API the DVR uploader uses.
    NSFW uploads return an empty img_url — derive the CDN URL from th_url:
      https://t3.pixhost.to/thumbs/ID/file.jpg -> https://img3.pixhost.to/images/ID/file.jpg
    """
    try:
        with open(path, "rb") as f:
            r = httpx.post(
                "https://api.pixhost.to/images",
                files={"img": (path.name, f, "image/jpeg")},
                data={"content_type": "1", "max_th_size": "420"},
                headers={"Accept": "application/json", "User-Agent": UA},
                timeout=180,
            )
        if r.status_code != 200:
            print(f"  pixhost upload {r.status_code}: {r.text[:150]}")
            return None
        d = r.json()
        img_url = (d.get("img_url") or "").strip()
        if not img_url:
            th = (d.get("th_url") or "").strip()
            if "/thumbs/" in th:
                img_url = th.replace("t3.pixhost.to", "img3.pixhost.to", 1).replace("t2.pixhost.to", "img2.pixhost.to", 1) \
                            .replace("t1.pixhost.to", "img1.pixhost.to", 1) \
                            .replace("/thumbs/", "/images/", 1)
        return img_url or None
    except Exception as e:
        print(f"  pixhost upload error: {e}")
        return None


def verify_image(url: str) -> bool:
    try:
        r = httpx.get(url, headers={"User-Agent": UA}, timeout=60, follow_redirects=True)
        return r.status_code == 200 and r.content[:2] == b"\xff\xd8" and len(r.content) > 20_000
    except Exception:
        return False


def update_row(rec_id: str, new_url: str, original_url: str, mirrors: Optional[Dict[str, Any]]) -> bool:
    """Conditional PATCH: only lands if sprite_url is still the original we
    downloaded, so a concurrent ingester write can never be overwritten by us.
    Returns False when the row moved underneath us (caller skips; the marker
    re-picks the row on a later run)."""
    merged = dict(mirrors or {})
    merged.setdefault("PixhostFull", original_url)
    r = httpx.patch(
        REST,
        params={"id": f"eq.{rec_id}", "sprite_url": f"eq.{original_url}"},
        json={"sprite_url": new_url, "sprite_mirrors": merged},
        headers={**rest_headers(), "Prefer": "return=minimal"},
        timeout=30,
    )
    if r.status_code == 404:
        print(f"  {rec_id[:8]}: row changed underneath us — skipping (re-picked later)")
        return False
    if r.status_code not in (200, 204):
        print(f"  UPDATE failed {r.status_code}: {r.text[:150]}")
        return False
    return True


def process(rec: Dict[str, Any]) -> bool:
    rid = rec["id"]
    url = (rec.get("sprite_url") or "").strip()
    if not is_unprocessed_original(url):
        return False
    before = rec.get("sprite_mirrors") or {}
    # The frontend prefers mirrors.SpriteSmall over sprite_url, so a surviving
    # mirror keeps the small sheet in use even if a fleet writer reverts
    # sprite_url. In that case just re-assert sprite_url (conditional PATCH,
    # no re-upload needed).
    small_existing = (before.get("SpriteSmall") or "").strip()
    if small_existing and "pixhost.to" in small_existing:
        if update_row(rid, small_existing, url, before):
            print(f"  {rid[:8]}: re-asserted sprite_url from existing SpriteSmall mirror")
            return True
        return False
    with tempfile.TemporaryDirectory() as td:
        src = Path(td) / "src.jpg"
        out = Path(td) / "small.jpg"
        if not download_sprite(url, src):
            return False
        w = probe_width(src)
        if not w or w < MIN_SOURCE_WIDTH:
            print(f"  {rid[:8]}: width {w} — skip")
            return False
        if not shrink(src, out):
            return False
        new_size = out.stat().st_size
        old_size = src.stat().st_size
        if new_size >= old_size * 0.85:
            print(f"  {rid[:8]}: shrink ineffective ({old_size}->{new_size}) — skip")
            return False
        upload_name = f"sprite_s_{rid.replace('-', '')[:12]}.jpg"
        target = out.with_name(upload_name)
        out.rename(target)
        new_url = pixhost_upload(target)
        if not new_url or "pixhost.to" not in new_url:
            return False
        if not verify_image(new_url):
            print(f"  {rid[:8]}: new URL failed verification")
            return False
        after = dict(before)
        after["SpriteSmall"] = new_url
        if not update_row(rid, new_url, url, after):
            return False
        print(f"  {rid[:8]}: {old_size // 1024} KB -> {new_size // 1024} KB  {new_url[:80]}")
        return True


def main() -> int:
    if not SERVICE_KEY:
        print("SUPABASE_SERVICE_ROLE_KEY not set")
        return 1
    total_ok = 0
    for label, order, limit in (("newest", "desc", NEWEST_PER_RUN), ("oldest", "asc", OLDEST_PER_RUN)):
        try:
            rows = fetch_batch(order, limit * 2)  # extra headroom for skips
        except Exception as e:
            print(f"fetch {label} failed: {e}")
            continue
        candidates = [r for r in rows if is_unprocessed_original((r.get("sprite_url") or "").strip())][:limit]
        print(f"[{label}] {len(candidates)} candidates")
        for rec in candidates:
            if process(rec):
                total_ok += 1
            time.sleep(UPLOAD_PAUSE_S)
    print(f"done: {total_ok} sprites shrunk")
    return 0


if __name__ == "__main__":
    sys.exit(main())
