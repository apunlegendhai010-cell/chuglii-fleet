"""
repair_thumbnails.py — one-off DB repair for recordings whose PRIMARY
thumbnail host is dead while a healthy mirror exists.

Populations targeted (measured 2026-12-13 over all 24,851 recordings):
  - thumbnail_url on iili.io: many old links are expired (404 measured)
  - catbox-primary rows with NO pixhost mirror: catbox blocks/flakes from
    browsers and can never be proxied (NO_PROXY_HOSTS)

For each candidate the CURRENT primary is probed through the exact browser
path (/api/media?...&w=640&fmt=webp&_mv=3, catbox loads direct). Only rows
whose primary actually fails get rewritten — to the best healthy mirror by
priority (pixhost > imgchest > imgpile > ibb > other), verified before the
PATCH. The PATCH is conditional (thumbnail_url eq the probed original) so a
concurrent fleet writer is never stomped.

Usage: python repair_thumbnails.py [--dry-run] [--limit N]
"""

from __future__ import annotations

import os
import sys
import time
import urllib.parse
from typing import Any, Dict, List, Optional, Tuple

import httpx

SUPABASE_URL = (os.environ.get("SUPABASE_URL") or "https://supabase.chuglii.in").rstrip("/")
SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_ANON_KEY") or ""
REST = f"{SUPABASE_URL}/rest/v1/recordings"
PROXY_BASE = "https://chuglii.in/api/media"

MIRROR_PRIORITY = ["pixhost", "imgchest", "imgpile", "ibb", "freeimage", "catbox"]

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

DRY_RUN = "--dry-run" in sys.argv
LIMIT = 5000
if "--limit" in sys.argv:
    LIMIT = int(sys.argv[sys.argv.index("--limit") + 1])


def rest_headers() -> Dict[str, str]:
    return {"apikey": SERVICE_KEY, "Authorization": f"Bearer {SERVICE_KEY}"}


def rest_get(params: Dict[str, str]) -> List[Dict[str, Any]]:
    """GET with retries — the self-hosted origin answers 530 while the
    Cloudflare tunnel flips between session handoffs."""
    last: Optional[httpx.HTTPStatusError] = None
    for attempt in range(6):
        try:
            r = httpx.get(REST, params=params, headers=rest_headers(), timeout=60)
            r.raise_for_status()
            return r.json()
        except httpx.HTTPStatusError as e:
            last = e
            code = e.response.status_code
            if code < 500:
                raise
            wait = 20 * (attempt + 1)
            print(f"  origin {code}, retrying in {wait}s (attempt {attempt + 1}/6)")
            time.sleep(wait)
    raise last if last else RuntimeError("unreachable")


def fetch_candidates() -> List[Dict[str, Any]]:
    """iili.io primaries (expired-host population) + catbox primaries with no
    pixhost mirror (flaky-host population), paged over the whole catalog."""
    out: List[Dict[str, Any]] = []
    offset = 0
    while offset < 30000:
        rows = rest_get({
            "select": "id,thumbnail_url,thumbnail_mirrors",
            "or": "(thumbnail_url.like.*iili.io*,thumbnail_url.like.*catbox.moe*)",
            "order": "created_at.desc",
            "limit": "1000",
            "offset": str(offset),
        })
        if not isinstance(rows, list) or not rows:
            break
        for rec in rows:
            if not isinstance(rec, dict):
                continue
            t = (rec.get("thumbnail_url") or "").strip()
            m = rec.get("thumbnail_mirrors") if isinstance(rec.get("thumbnail_mirrors"), dict) else {}
            mirror_vals = [v for v in m.values() if isinstance(v, str) and v.startswith("http")]
            has_pixhost_mirror = any("pixhost" in v for v in mirror_vals)
            if "iili.io" in t:
                out.append(rec)
            elif "catbox" in t and not has_pixhost_mirror:
                out.append(rec)
        offset += len(rows)
        if len(out) >= LIMIT:
            break
    return out[:LIMIT]


def proxied(url: str) -> str:
    if "catbox" in url:
        return url  # catbox loads direct in browsers; the proxy cannot reach it
    sep = "&" if "?" in url else "?"
    return f"{PROXY_BASE}?url={urllib.parse.quote(url, safe='')}{sep}w=640&fmt=webp&_mv=3"


def probe(url: str) -> Tuple[bool, int]:
    """True + byte size when the URL serves a real image."""
    try:
        r = httpx.get(proxied(url), headers={"User-Agent": UA}, timeout=30, follow_redirects=True)
        return (r.status_code == 200 and len(r.content) > 1000
                and r.headers.get("content-type", "").lower().startswith("image/")), len(r.content)
    except Exception:
        return False, 0


def best_mirror(mirrors: Dict[str, Any]) -> Optional[str]:
    vals = {k: v for k, v in (mirrors or {}).items() if isinstance(v, str) and v.startswith("http")}
    for tag in MIRROR_PRIORITY:
        for k, v in vals.items():
            if tag in k.lower() or tag in v:
                ok, _ = probe(v)
                if ok:
                    return v
    # no priority hit — try whatever exists
    for v in vals.values():
        ok, _ = probe(v)
        if ok:
            return v
    return None


def update(rec_id: str, old_url: str, new_url: str) -> bool:
    r = httpx.patch(
        REST,
        params={"id": f"eq.{rec_id}", "thumbnail_url": f"eq.{old_url}"},
        json={"thumbnail_url": new_url},
        headers={**rest_headers(), "Prefer": "return=minimal"},
        timeout=30,
    )
    return r.status_code in (200, 204)


def main() -> int:
    if not SERVICE_KEY:
        print("SUPABASE_SERVICE_ROLE_KEY not set")
        return 1
    cands = fetch_candidates()
    print(f"candidates: {len(cands)}")
    fixed = healthy = unrepaired = 0
    for rec in cands:
        rid = rec["id"]
        t = (rec.get("thumbnail_url") or "").strip()
        ok, size = probe(t)
        if ok:
            healthy += 1
            continue
        mirror = best_mirror(rec.get("thumbnail_mirrors") or {})
        if not mirror:
            unrepaired += 1
            print(f"  {rid[:8]}: primary dead, NO healthy mirror — left as-is ({t[:70]})")
            continue
        if DRY_RUN:
            print(f"  {rid[:8]}: WOULD fix {t[:60]} -> {mirror[:70]}")
            fixed += 1
            continue
        if update(rid, t, mirror):
            fixed += 1
            print(f"  {rid[:8]}: fixed ({size}B fail -> mirror) {mirror[:70]}")
        else:
            print(f"  {rid[:8]}: update skipped (row changed underneath)")
    print(f"done: healthy={healthy} fixed={fixed} unrepaired={unrepaired}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
