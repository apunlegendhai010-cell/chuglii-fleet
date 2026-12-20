"""Backfill: translate existing studios titles to English.

Reads scraper.madouer_videos / scraper.dasj91_videos rows with a missing or
empty title_en, translates each title via Google Translate, and writes
title_en back through the per-site scraper_update_{site}_title_en RPCs.

Usage:
    python -X utf8 scraper/categories/studios/translate_backfill.py [--limit N]
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

_REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(_REPO_ROOT))

from scraper.categories._translate_common import run_backfill_batch  # noqa: E402
from scraper.categories.studios.translate import (  # noqa: E402
    cooldown_remaining,
    save_cache,
    translate_to_en,
)
from scraper.db import call_supabase_rpc, get_supabase_client  # noqa: E402


def fetch_pending(limit: int, site: str = "madouer") -> List[Dict[str, Any]]:
    """Fetches rows whose title_en is missing/empty via the per-site get RPC.

    The RPC has no 'title_en IS NULL' filter, so the whole table is walked.
    Stopping after ``limit`` oldest rows meant this script kept re-reading the
    same already-translated head of the table and reported "0 rows need titles"
    while hundreds of untranslated rows sat further down.
    """
    supabase = get_supabase_client()
    pending: List[Dict[str, Any]] = []
    batch = 500
    offset = 0
    scanned = 0
    while len(pending) < limit:
        res = (
            supabase.rpc(
                f"scraper_get_{site}_videos",
                {
                    "p_category": None,
                    "p_tag": None,
                    "p_search": None,
                    "p_sort": "oldest",
                    "p_limit": batch,
                    "p_offset": offset,
                },
            )
            .execute()
            .data
            or []
        )
        if not res:
            break
        scanned += len(res)
        offset += len(res)
        pending.extend(r for r in res if not (r.get("title_en") or "").strip())
        if len(res) < batch:
            break
    print(f"[*] [{site}] scanned {scanned} row(s); {len(pending)} need an English title")
    return pending[:limit]


def update_title_en(items: List[Dict[str, Any]], site: str = "madouer") -> int:
    res = call_supabase_rpc(f"scraper_update_{site}_title_en", {"items": items})
    if isinstance(res, dict):
        return int(res.get("updated") or 0)
    return len(items)


def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill English titles for studios videos")
    parser.add_argument("--limit", type=int, default=100000, help="Max rows to process")
    parser.add_argument("--max-minutes", type=float, default=8.0, help="Wall-clock budget per site in minutes")
    args = parser.parse_args()

    total_ok = total_fail = 0
    for site in ("madouer", "dasj91", "madouhd"):
        pending = fetch_pending(args.limit, site)
        print(f"[*] [{site}] {len(pending)} rows need English titles")
        if not pending:
            continue
        ok, fail = _run_site(site, pending, max_minutes=args.max_minutes)
        total_ok += ok
        total_fail += fail
    print(f"[DONE] translated={total_ok} failed={total_fail}")
    return 0


def _run_site(site: str, pending: List[Dict[str, Any]], max_minutes: float = 8.0) -> tuple:
    return run_backfill_batch(
        pending,
        translate_fn=translate_to_en,
        save_cache_fn=save_cache,
        flush_fn=lambda batch: update_title_en(batch, site),
        build_item_fn=lambda row, en: {
            # The update RPC matches on id or source_post_id; sending
            # both makes the write exact whichever key it prefers.
            "id": row.get("id"),
            "source_site": row.get("source_site") or site,
            "source_post_id": str(row.get("source_post_id") or ""),
            "title_en": en,
        },
        cooldown_remaining_fn=cooldown_remaining,
        max_minutes=max_minutes,
    )


if __name__ == "__main__":
    raise SystemExit(main())
