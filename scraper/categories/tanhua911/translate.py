"""Google Translate support for 911tanhua using an isolated cache."""

from __future__ import annotations

import json
import os
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Dict, Optional

_TRANSLATE_URL = (
    "https://translate.googleapis.com/translate_a/single"
    "?client=gtx&sl=zh-CN&tl=en&dt=t&dj=1&q="
)
_CACHE_PATH = Path(__file__).resolve().parent / "translation_cache.json"
_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\u3000-\u303f\uff01-\uff5e]")
_REQUEST_TIMEOUT = 12.0
_MAX_RETRIES = 3

_cache: Dict[str, Optional[str]] = {}
_cache_loaded = False
_cache_dirty = False

_FAIL_STREAK_LIMIT = 5
_fail_streak = 0
_endpoint_down_until = 0.0
_COOLDOWN_BASE = float(os.environ.get("SCRAPER_TRANSLATE_COOLDOWN", "60"))
_COOLDOWN_MAX = 300.0
_MIN_INTERVAL = float(os.environ.get("SCRAPER_TRANSLATE_INTERVAL", "0.15"))
_last_request_at = 0.0


def _load_cache() -> None:
    global _cache, _cache_loaded
    if _cache_loaded:
        return
    try:
        if _CACHE_PATH.exists():
            _cache = json.loads(_CACHE_PATH.read_text(encoding="utf-8"))
    except Exception:
        _cache = {}
    _cache_loaded = True


def save_cache() -> None:
    """Persist the local translation cache when dirty."""
    global _cache_dirty
    if not _cache_dirty:
        return
    try:
        _CACHE_PATH.write_text(
            json.dumps(_cache, ensure_ascii=False, indent=0), encoding="utf-8"
        )
        _cache_dirty = False
    except Exception:
        pass


def has_cjk(text: str) -> bool:
    """True when text contains CJK characters needing translation."""
    return bool(text and _CJK_RE.search(text))


def is_throttled() -> bool:
    """True while the endpoint backoff window is active."""
    return time.time() < _endpoint_down_until


def cooldown_remaining() -> float:
    """Seconds left in the current backoff window (0.0 when healthy)."""
    return max(0.0, _endpoint_down_until - time.time())


def translate_to_en(text: str, retries: int = _MAX_RETRIES) -> Optional[str]:
    """Translate CJK title text to English via Google Translate."""
    global _cache_dirty, _fail_streak, _endpoint_down_until, _last_request_at
    if not text or not str(text).strip():
        return None
    text = str(text).strip()
    if not has_cjk(text):
        return text

    _load_cache()
    if text in _cache:
        return _cache[text]

    now = time.time()
    if now < _endpoint_down_until:
        return None
    if _MIN_INTERVAL > 0:
        wait = (_last_request_at + _MIN_INTERVAL) - now
        if wait > 0:
            time.sleep(wait)

    url = _TRANSLATE_URL + urllib.parse.quote(text[:450])
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/124.0 Safari/537.36"
                    )
                },
            )
            _last_request_at = time.time()
            with urllib.request.urlopen(req, timeout=_REQUEST_TIMEOUT) as resp:
                payload = json.loads(resp.read().decode("utf-8", "replace"))
            _fail_streak = 0
            _endpoint_down_until = 0.0
            sentences = payload.get("sentences") or []
            translated = "".join(
                s.get("trans", "") for s in sentences if isinstance(s, dict)
            ).strip()
            if translated:
                _cache[text] = translated
                _cache_dirty = True
                return translated
            _cache[text] = None
            _cache_dirty = True
            return None
        except Exception:
            if attempt < retries - 1:
                time.sleep(0.8 * (attempt + 1))

    _fail_streak += 1
    if _fail_streak >= _FAIL_STREAK_LIMIT:
        cool = min(
            _COOLDOWN_MAX,
            _COOLDOWN_BASE * (2 ** max(0, _fail_streak - _FAIL_STREAK_LIMIT)),
        )
        _endpoint_down_until = time.time() + cool
    return None
