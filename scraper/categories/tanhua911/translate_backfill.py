"""Backfill: translate existing 911tanhua titles to English."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any, Dict, List

_REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(_REPO_ROOT))

from scraper.categories._translate_common import run_backfill_batch  # noqa: E402
from scraper.categories.tanhua911.translate import (  # noqa: E402
    cooldown_remaining,
    save_cache,
    translate_to_en,
)
from scraper.db import call_supabase_rpc, get_supabase_client  # noqa: E402


def fetch_pending(limit: int) -> List[Dict[str, Any]]:
    """Fetch rows whose title_en is missing or empty."""
    supabase = get_supabase_client()
    pending: List[Dict[str, Any]] = []
    batch = 500
    offset = 0
    scanned = 0
    while len(pending) < limit:
        res = (
            supabase.rpc(
                "scraper_get_tanhua911_videos",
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
    print(f"[*] [tanhua911] scanned {scanned} row(s); {len(pending)} need an English title")
    return pending[:limit]


def update_title_en(items: List[Dict[str, Any]]) -> int:
    """Persist translated titles via scraper_update_tanhua911_title_en."""
    res = call_supabase_rpc("scraper_update_tanhua911_title_en", {"items": items})
    if isinstance(res, dict):
        return int(res.get("updated") or 0)
    return len(items)


def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill English titles for 911tanhua videos")
    parser.add_argument("--limit", type=int, default=100000, help="Max rows to process")
    parser.add_argument("--max-minutes", type=float, default=6.0, help="Wall-clock budget in minutes")
    args = parser.parse_args()

    pending = fetch_pending(args.limit)
    print(f"[*] [tanhua911] {len(pending)} rows need English titles")
    if not pending:
        print("[DONE] translated=0 failed=0")
        return 0

    ok, fail = run_backfill_batch(
        pending,
        translate_fn=translate_to_en,
        save_cache_fn=save_cache,
        flush_fn=update_title_en,
        build_item_fn=lambda row, en: {
            "id": row.get("id"),
            "source_post_id": str(row.get("source_post_id") or ""),
            "title_en": en,
        },
        cooldown_remaining_fn=cooldown_remaining,
        max_minutes=args.max_minutes,
    )
    print(f"[DONE] translated={ok} failed={fail}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
