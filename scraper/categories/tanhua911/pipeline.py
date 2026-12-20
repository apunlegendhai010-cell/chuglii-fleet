"""911 Tanhua category pipeline (911tanhua.com -> scraper.tanhua911_videos)."""

from __future__ import annotations

import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

CURRENT_DIR = Path(__file__).resolve().parent
SOURCES_DIR = CURRENT_DIR / "sources"
SCRAPER_DIR = CURRENT_DIR.parent.parent
PROJECT_ROOT = SCRAPER_DIR.parent

for p in [str(PROJECT_ROOT), str(SCRAPER_DIR), str(CURRENT_DIR), str(SOURCES_DIR)]:
    if p not in sys.path:
        sys.path.insert(0, p)

from scraper import budget
from scraper.categories.listing_errors import ListingUnavailable
from scraper.categories.tanhua911.categories import DEFAULT_CATEGORIES, category_info
from scraper.categories.tanhua911.polish import polish_tanhua911_record
from scraper.categories.tanhua911.sources import SOURCES
from scraper.categories.tanhua911.translate import save_cache as save_translation_cache

CHECKPOINT_FILE = CURRENT_DIR / "checkpoint.json"
KNOWN_IDS_FILE = CURRENT_DIR / "known_post_ids.json"
PROGRESS_FILE = CURRENT_DIR / "progress.json"

SITE_KEY = "tanhua911"
KNOWN_ID_SITE = SITE_KEY

DEFAULT_CHECKPOINTS: Dict[str, Any] = {
    "total_ingested": 0,
}
for _slug in DEFAULT_CATEGORIES:
    _info = category_info(_slug)
    DEFAULT_CHECKPOINTS[f"{SITE_KEY}:{_slug}"] = {
        "current_page": 1,
        "max_pages": int(_info.get("max_pages") or 50),
    }


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_checkpoints() -> Dict[str, Any]:
    from scraper.progress import load_checkpoint as _load

    state = _load("tanhua911_multi", CHECKPOINT_FILE, DEFAULT_CHECKPOINTS)
    for slug in DEFAULT_CATEGORIES:
        _info = category_info(slug)
        state.setdefault(
            f"{SITE_KEY}:{slug}",
            {"current_page": 1, "max_pages": int(_info.get("max_pages") or 50)},
        )
    return state


def save_checkpoints(state: Dict[str, Any]) -> bool:
    from scraper.progress import save_checkpoint as _save

    state["timestamp"] = time.strftime("%Y-%m-%d %H:%M:%S")
    return _save("tanhua911_multi", state, CHECKPOINT_FILE)


def load_known_ids() -> Set[str]:
    from scraper.progress import load_known_ids as _load

    ids: Set[str] = _load(KNOWN_ID_SITE, KNOWN_IDS_FILE, prefix=True, limit=200000)
    save_known_ids(ids)
    return ids


def save_known_ids(
    known_ids: Set[str],
    new_ids: Optional[Set[str]] = None,
    status: str = "stored",
) -> None:
    from scraper.progress import mark_known_ids, save_known_ids as _save

    if new_ids:
        mark_known_ids(new_ids, status=status)
    _save(KNOWN_IDS_FILE, known_ids)


def load_progress() -> Dict[str, Any]:
    from scraper.progress import load_progress as _load

    return _load("tanhua911_progress", PROGRESS_FILE, {"status": "idle", "categories": {}})


def save_progress(progress: Dict[str, Any]) -> bool:
    from scraper.progress import save_progress as _save

    progress["updated_at"] = _now_iso()
    return _save("tanhua911_progress", progress, PROGRESS_FILE)


def init_category_progress(
    progress: Dict[str, Any], cat_key: str, *, start_page: int, end_page: int, mode: str
) -> Dict[str, Any]:
    cats = progress.setdefault("categories", {})
    cats[cat_key] = {
        "category": cat_key,
        "mode": mode,
        "status": "running",
        "start_page": start_page,
        "end_page": end_page,
        "current_page": start_page - 1,
        "pages_crawled": 0,
        "items_found": 0,
        "items_new": 0,
        "skipped_known": 0,
        "skipped_dead": 0,
        "skipped_unresolved": 0,
        "upserted": 0,
        "errors": 0,
        "last_error": None,
        "started_at": _now_iso(),
        "finished_at": None,
    }
    progress["status"] = "running"
    progress.setdefault("started_at", _now_iso())
    save_progress(progress)
    return cats[cat_key]


def finish_category_progress(
    progress: Dict[str, Any], cat_key: str, stats: Dict[str, Any], status: str = "completed"
) -> None:
    cats = progress.setdefault("categories", {})
    cp = cats.setdefault(cat_key, {"category": cat_key})
    cp.update({
        "status": status,
        "pages_crawled": stats.get("pages_crawled", cp.get("pages_crawled", 0)),
        "items_found": stats.get("items_found", cp.get("items_found", 0)),
        "items_new": stats.get("items_new", cp.get("items_new", 0)),
        "skipped_known": stats.get("skipped_known", cp.get("skipped_known", 0)),
        "skipped_dead": stats.get("skipped_dead", cp.get("skipped_dead", 0)),
        "skipped_unresolved": stats.get("skipped_unresolved", cp.get("skipped_unresolved", 0)),
        "upserted": stats.get("upserted", cp.get("upserted", 0)),
        "errors": stats.get("errors", cp.get("errors", 0)),
        "last_error": stats.get("last_error", cp.get("last_error")),
        "finished_at": _now_iso(),
    })
    save_progress(progress)


def log_progress(cat_key: str, stats: Dict[str, Any], *, page_num=None, end_page=None) -> None:
    prefix = f"[PROGRESS][{cat_key}]"
    page_part = f" page {page_num}/{end_page}" if page_num and end_page else ""
    print(
        f"{prefix}{page_part} | crawled={stats.get('pages_crawled',0)} found={stats.get('items_found',0)} "
        f"new={stats.get('items_new',0)} skipped={stats.get('skipped_known',0)} dead={stats.get('skipped_dead',0)} "
        f"unresolved={stats.get('skipped_unresolved',0)} upserted={stats.get('upserted',0)} errors={stats.get('errors',0)}"
    )


ENRICH_WORKERS = max(1, int(os.environ.get("SCRAPER_ENRICH_WORKERS", "8")))


def enrich_items_concurrently(
    source_module, items: List[Dict[str, Any]], max_workers: Optional[int] = None
) -> List[Dict[str, Any]]:
    """Enrich listing items concurrently."""
    if not items:
        return []
    workers = ENRICH_WORKERS if max_workers is None else max_workers
    enriched: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(source_module.enrich_detail, item): item for item in items}
        for future in as_completed(futures):
            item = futures[future]
            try:
                enriched.append(future.result())
            except Exception as e:
                print(f"[!] Error enriching tanhua911 item {item.get('detail_url')}: {e}")
                enriched.append(item)
    return enriched


def run_category_crawl(
    site_key: str,
    category_id: str,
    start_page: int,
    max_pages: int,
    known_ids: Set[str],
    dry_run: bool = False,
    jitter: float = 1.0,
    new_only: bool = False,
    progress: Optional[Dict[str, Any]] = None,
    deadline: Optional[float] = None,
) -> Dict[str, Any]:
    """Run crawl for one 911tanhua.com category slug."""
    source_mod = SOURCES.get(site_key)
    if not source_mod:
        return {"items_found": 0, "items_new": 0, "errors": 1, "last_error": f"unknown site: {site_key}"}

    info = category_info(category_id)
    if not info:
        return {"items_found": 0, "items_new": 0, "errors": 0}

    cat_key = f"{site_key}:{category_id}"
    mode = "new_only" if new_only else "resume"
    end_page = start_page + max_pages - 1
    if progress is not None:
        init_category_progress(progress, cat_key, start_page=start_page, end_page=end_page, mode=mode)

    print("\n=======================================================")
    print(f"CRAWLING {site_key.upper()} | {info.get('cn')} / {info.get('en')} | Pages {start_page} to {end_page} [{mode}]")
    print("=======================================================")

    stats: Dict[str, Any] = {
        "items_found": 0,
        "items_new": 0,
        "skipped_known": 0,
        "skipped_dead": 0,
        "skipped_unresolved": 0,
        "pages_crawled": 0,
        "upsert_failed": False,
        "detected_max_pages": None,
        "stopped_early": False,
        "deadline_hit": False,
        "upserted": 0,
        "errors": 0,
        "last_error": None,
        "true_max_pages": None,
    }
    known_page_streak = 0

    for page_idx in range(max_pages):
        page_num = start_page + page_idx
        if budget.expired(deadline):
            stats["deadline_hit"] = True
            print(f"    [BUDGET] {cat_key}: stopping at page {page_num} (feed deadline reached).")
            break

        try:
            cards, detected_max = source_mod.scrape_listing(category_id, page_num)
        except ListingUnavailable as e:
            print(f"[!] {cat_key} page {page_num} unavailable ({e}); zone left incomplete for retry.")
            stats["errors"] += 1
            stats["last_error"] = f"listing unavailable on page {page_num}: {e}"
            stats["listing_unavailable"] = True
            if progress is not None:
                cp = progress.setdefault("categories", {}).setdefault(cat_key, {})
                cp["last_error"] = stats["last_error"]
                save_progress(progress)
            break

        if isinstance(detected_max, int) and detected_max > 0:
            stats["detected_max_pages"] = max(stats.get("detected_max_pages") or 0, detected_max)

        if not cards:
            end = max(0, page_num - 1)
            stats["true_max_pages"] = end
            print(f"[-] No cards on {cat_key} page {page_num}; true end = page {end}.")
            break

        stats["pages_crawled"] += 1
        stats["items_found"] += len(cards)

        new_cards = [
            c for c in cards
            if f"{site_key}:video:{c.get('source_post_id')}" not in known_ids
        ]
        skipped = len(cards) - len(new_cards)
        stats["skipped_known"] += skipped
        print(f"    [{cat_key}] Page {page_num}: {len(cards)} cards, {len(new_cards)} new, {skipped} previously seen.")

        if not new_cards:
            known_page_streak += 1
            if new_only and known_page_streak >= 2:
                stats["stopped_early"] = True
                print(f"    [{cat_key}] New-only mode: hit {known_page_streak} known pages in a row, stopping early.")
                break
            time.sleep(jitter)
            continue
        known_page_streak = 0

        for card in new_cards:
            card["raw_payload"] = {"category_id": category_id}

        enriched = enrich_items_concurrently(source_mod, new_cards, max_workers=ENRICH_WORKERS)

        batch_to_upsert: List[Dict[str, Any]] = []
        pending_ids: Set[str] = set()
        confirmed_ids: Set[str] = set()
        unresolved_titles: List[str] = []

        for raw in enriched:
            item_key = f"{site_key}:video:{raw.get('source_post_id')}"
            if raw.get("dead"):
                unresolved_titles.append(str(raw.get("title") or "untitled"))
                continue
            try:
                polished = polish_tanhua911_record(raw)
                if not polished.get("full_video_url"):
                    unresolved_titles.append(str(polished.get("title") or "untitled"))
                    continue
                batch_to_upsert.append(polished)
                pending_ids.add(item_key)
                stats["items_new"] += 1
            except Exception as e:
                print(f"[!] Error polishing {cat_key} post {raw.get('source_post_id')}: {e}")

        if unresolved_titles:
            stats["skipped_unresolved"] += len(unresolved_titles)

        upsert_succeeded = not batch_to_upsert
        if not dry_run and batch_to_upsert:
            deduped = {(r.get("source_site"), str(r.get("source_post_id"))): r for r in batch_to_upsert}
            final_batch = list(deduped.values())
            try:
                from scraper.db import rpc_result_succeeded, upsert_tanhua911_videos_batch

                result = upsert_tanhua911_videos_batch(final_batch)
                upsert_succeeded = rpc_result_succeeded(result)
                if upsert_succeeded:
                    stats["upserted"] += len(final_batch)
                    confirmed_ids.update(pending_ids)
                    try:
                        save_translation_cache()
                    except Exception:
                        pass
                else:
                    stats["errors"] += 1
                    stats["last_error"] = str(result.get("error") or result)
                    stats["upsert_failed"] = True
            except Exception as e:
                upsert_succeeded = False
                stats["upsert_failed"] = True
                stats["errors"] += 1
                stats["last_error"] = str(e)
                print(f"[!] Supabase tanhua911 upsert error: {e}")

        if upsert_succeeded and confirmed_ids:
            known_ids.update(confirmed_ids)
            save_known_ids(known_ids, new_ids=confirmed_ids)

        if progress is not None:
            cp = progress.setdefault("categories", {}).setdefault(cat_key, {})
            cp["current_page"] = page_num
            save_progress(progress)
        log_progress(cat_key, stats, page_num=page_num, end_page=end_page)

        time.sleep(jitter)

    if progress is not None:
        status = "failed" if stats["errors"] and not stats["upserted"] else "completed"
        finish_category_progress(progress, cat_key, stats, status=status)

    return stats


def run_tanhua911_pipeline(
    categories: Optional[List[str]] = None,
    check_head: bool = True,
    pages_per_category: int = 1,
    dry_run: bool = False,
    deadline: Optional[float] = None,
) -> Dict[str, Any]:
    """Standalone pipeline runner for all configured 911tanhua categories."""
    from scraper.progress import finalize_status

    checkpoints = load_checkpoints()
    known_ids = load_known_ids()
    progress = load_progress()
    targets = categories or list(DEFAULT_CATEGORIES)

    total_upserted = 0
    failed: List[str] = []
    for slug in targets:
        if budget.expired(deadline):
            break
        cat_key = f"{SITE_KEY}:{slug}"
        cstate = checkpoints.setdefault(cat_key, {"current_page": 1, "max_pages": int(category_info(slug).get("max_pages") or 50)})
        if check_head:
            hstats = run_category_crawl(
                SITE_KEY, slug, 1, 1, known_ids, dry_run=dry_run, new_only=True, progress=progress, deadline=deadline
            )
            total_upserted += int(hstats.get("upserted", 0) or 0)

        curr = int(cstate.get("current_page", 1) or 1)
        mx = int(cstate.get("max_pages", 50) or 50)
        if curr <= mx:
            cstats = run_category_crawl(
                SITE_KEY, slug, curr, pages_per_category, known_ids, dry_run=dry_run, progress=progress, deadline=deadline
            )
            total_upserted += int(cstats.get("upserted", 0) or 0)
            if not cstats.get("upsert_failed"):
                crawled = int(cstats.get("pages_crawled", 0) or 0)
                if crawled > 0:
                    cstate["current_page"] = curr + crawled
            else:
                failed.append(slug)
            if isinstance(cstats.get("true_max_pages"), int):
                cstate["max_pages"] = max(1, cstats["true_max_pages"])
                cstate["current_page"] = max(2, cstats["true_max_pages"] + 1)
            elif isinstance(cstats.get("detected_max_pages"), int) and cstats["detected_max_pages"] > 0:
                cstate["max_pages"] = max(int(cstate.get("max_pages", 0) or 0), cstats["detected_max_pages"])
        checkpoints[cat_key] = cstate
        save_checkpoints(checkpoints)

    progress["status"] = finalize_status(progress, failed)
    progress["finished_at"] = _now_iso()
    progress["totals"] = {"upserted": total_upserted}
    save_progress(progress)
    return {"upserted": total_upserted, "failed": failed}
