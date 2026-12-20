"""Shared batched runner for category title translation backfills."""
from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Optional, Tuple


def run_backfill_batch(
    pending: List[Dict[str, Any]],
    *,
    translate_fn: Callable[[str], Optional[str]],
    save_cache_fn: Callable[[], None],
    flush_fn: Callable[[List[Dict[str, Any]]], int],
    build_item_fn: Callable[[Dict[str, Any], str], Dict[str, Any]],
    cooldown_remaining_fn: Optional[Callable[[], float]] = None,
    max_minutes: float = 8.0,
    batch_size: int = 50,
    sleep_seconds: float = 0.15,
    max_throttle_cycles: int = 2,
) -> Tuple[int, int]:
    """Translate pending rows incrementally, flushing batches and stopping
    early if the endpoint stays throttled or the time budget expires.

    Returns ``(translated_count, failed_count)``.
    """
    if not pending:
        return 0, 0

    deadline = time.time() + max(0.5, float(max_minutes)) * 60.0
    translated: List[Dict[str, Any]] = []
    ok = fail = 0
    throttle_cycles = 0
    ok_at_last_throttle = 0

    for i, row in enumerate(pending, 1):
        if time.time() >= deadline:
            print(f"    [translate] time budget ({max_minutes:.1f}m) reached; flushing {len(translated)} pending.")
            break

        if cooldown_remaining_fn is not None:
            wait = float(cooldown_remaining_fn() or 0.0)
            if wait > 0:
                if ok == ok_at_last_throttle:
                    throttle_cycles += 1
                else:
                    throttle_cycles = 1
                ok_at_last_throttle = ok
                remaining = deadline - time.time()
                if throttle_cycles >= max_throttle_cycles or wait + 5.0 >= remaining:
                    print(
                        f"    [translate] endpoint still throttled ({int(wait)}s cooldown); "
                        f"stopping early with {ok} translated."
                    )
                    break
                print(f"    [translate] waiting {int(wait)}s for endpoint cooldown before resuming...")
                time.sleep(min(wait + 0.5, max(0.0, remaining - 2.0)))

        title = str(row.get("title") or "")
        en = translate_fn(title)
        if en:
            translated.append(build_item_fn(row, en[:255]))
            ok += 1
        else:
            fail += 1

        if i % 25 == 0 or i == len(pending):
            print(f"    [{i}/{len(pending)}] translated={ok} failed={fail}")

        if len(translated) >= batch_size:
            n = flush_fn(translated)
            print(f"    [DB] wrote {n} title_en values")
            translated = []
            save_cache_fn()

        if sleep_seconds > 0 and i < len(pending):
            time.sleep(sleep_seconds)

    if translated:
        n = flush_fn(translated)
        print(f"    [DB] wrote {n} title_en values")
    save_cache_fn()
    return ok, fail
