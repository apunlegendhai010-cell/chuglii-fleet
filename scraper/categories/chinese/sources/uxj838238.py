"""
Source Scraper for uxj.838238.xyz (Chinese category, 95da.com network)

Site architecture (reverse-engineered):
  - Every page is an obfuscated loader: reversed-base64 payload -> document.write.
  - The decoded page embeds `j_b64 = '<base64 JSON>'` with ALL scrape-relevant
    data, plus a loadScript('/html/js/<rotating-id>.js') template reference.
  - Anti-bot is TLS/JA3 fingerprint filtering: plain HTTP clients get soft-404
    or a 403 interstitial; curl_cffi chrome124 impersonation gets 200.

Page types:
  /list/{cat_id}-{page}.html   listing  -> payload {p, l:{a:[20 items]}, cn, cc, ci, cl}
  /video/{id}.html             video    -> payload {cdn[8], name, l.a[12], m3, co, cn, ci, cl}
  /torrent/{id}.html           torrent  -> payload {name, l.a[12], ts, td, tr, tc, tc2, tt, tm, cn, ci, cl}

Soft-404 pages return HTTP 200 with a tiny error template -> detected by payload
presence, never by status code alone.
"""
import re
import json
import base64
import time
import shutil
import threading
import subprocess
from typing import List, Dict, Any, Optional, Tuple
from urllib.parse import parse_qs, urljoin, urlparse

try:
    from scrapling import Fetcher  # type: ignore
except Exception:  # pragma: no cover - vendored fallback
    import sys as _sys
    from pathlib import Path as _Path
    _vendored = _Path(__file__).resolve().parents[3]  # .../scraper
    if str(_vendored) not in _sys.path:
        _sys.path.insert(0, str(_vendored))
    try:
        from scrapling import Fetcher  # type: ignore
    except Exception:
        Fetcher = None

from scraper.categories.chinese.categories import (
    ALL_ENABLED_CATEGORIES,
    category_info,
    is_enabled,
)
from scraper.categories.listing_errors import ListingUnavailable
from scraper import net as _net

BASE_URL = "https://uxj.838238.xyz"
SOURCE_SITE = "uxj838238"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

_IMPERSONATE = "chrome124"
_fetcher = None


def _get_fetcher():
    global _fetcher
    if _fetcher is None:
        if Fetcher is None:
            raise RuntimeError("scrapling Fetcher unavailable; cannot scrape uxj838238")
        _fetcher = Fetcher(impersonate=_IMPERSONATE)
    return _fetcher


def fetch_page(url: str, timeout: int = 30, retries: int = 3) -> Optional[Any]:
    """Fetch via the shared Cloudflare-aware, cached HTTP layer."""
    page = _net.fetch(url, timeout=timeout, retries=retries)
    fetch_page.last_status = page.status if page is not None else None
    if page is not None and page.status == 200 and not page.challenge and not page.error:
        return page
    if page is not None and page.via != "dead-cache" and page.status not in (404, 410):
        reason = "Cloudflare challenge" if page.challenge else f"HTTP {page.status}"
        print(f"    [uxj838238] fetch failed {url}: {reason}")
    return None


# ─── Payload decoding ────────────────────────────────────────────────────────

_RE_DECODER_FN = re.compile(r"function (\w+)\(\w+\)\{var \w+\s*=\s*window\.atob")
_RE_J_B64 = re.compile(r"j_b64\s*=\s*'([^']+)'")
_RE_LOAD_TEMPLATE = re.compile(r"loadScript\(\s*['\"](/(?:html/)?js/[^'\"]+)['\"]")
_RE_TEMPLATE_B64 = re.compile(r"var\s+\w+\s*=\s*['\"]([A-Za-z0-9+/=]{100,})['\"]")
_RE_NAV_LIST_PHP = re.compile(r'href=["\'](/list\.php\?id=(\d+)[^"\']*)["\'][^>]*>(.*?)</a>', re.S)
_RE_NAV_LIST_HTML = re.compile(r'href=["\'](/list/(\d+)-1\.html)["\'][^>]*>(.*?)</a>', re.S)
_RE_D_LABEL = re.compile(r"d\(\s*['\"]([A-Za-z0-9+/=]+)['\"]\s*\)")

_CAT_MAP_LOCK = threading.Lock()
_LIVE_CAT_MAP: Dict[Tuple[str, str], str] = {}
_LIVE_CAT_FETCHED_AT = 0.0
_LIVE_CAT_TTL = 1800.0


def _decode_inner_b64(html: str) -> str:
    """Decode the outer reversed-base64 wrapper into the inner page HTML."""
    if not html:
        return ""
    m_fn = _RE_DECODER_FN.search(html)
    if m_fn:
        fn = m_fn.group(1)
        start = html.find(fn + "('")
        if start >= 0:
            start += len(fn) + 2
            reversed_mode = True
            end = html.find("'.split", start)
            if end < 0:
                end = html.find("')", start)
                reversed_mode = False
            if end >= 0:
                encoded = html[start:end]
                raw = encoded[::-1] if reversed_mode else encoded
                try:
                    return base64.b64decode(raw).decode("utf-8", errors="replace")
                except Exception:
                    pass
    if "j_b64" in html or "list.php" in html or "err-msg" in html:
        return html
    return ""


def _decode_payload_from_inner(inner_html: str) -> Optional[Dict[str, Any]]:
    if not inner_html:
        return None
    m_json = _RE_J_B64.search(inner_html)
    if not m_json:
        return None
    try:
        return json.loads(base64.b64decode(m_json.group(1)).decode("utf-8"))
    except Exception:
        return None


def decode_payload(html: str) -> Optional[Dict[str, Any]]:
    """
    Decodes the obfuscated loader into the page's j_b64 JSON payload.
    Returns None when the page has no payload (soft-404 / interstitial / error).
    """
    if not html or len(html) < 800:
        return None
    return _decode_payload_from_inner(_decode_inner_b64(html))


def _is_category_id_error(inner_html: str) -> bool:
    """True when uxj answered with '栏目ID错误' (rotated/invalid category ID)."""
    return bool(inner_html and ("栏目ID错误" in inner_html or 'class="err-msg"' in inner_html))


def extract_template_url(html: str) -> str:
    """Extracts the rotating /(html/)?js/<id>.js template reference (best effort)."""
    try:
        decoded = _decoded_inner_html(html)
        m = _RE_LOAD_TEMPLATE.search(decoded)
        if m:
            return m.group(1)
    except Exception:
        pass
    return ""


def _decoded_inner_html(html: str) -> str:
    return _decode_inner_b64(html)


def _parse_nav_links(tpl_html: str) -> Dict[Tuple[str, str], str]:
    """Parse homepage/template nav links into ``{(cn, content_type): live_id}``."""
    raw_pairs: List[Tuple[str, str]] = []
    seen = set()
    for pat in (_RE_NAV_LIST_PHP, _RE_NAV_LIST_HTML):
        for m in pat.finditer(tpl_html or ""):
            lid = m.group(2)
            body = m.group(3)
            dm = _RE_D_LABEL.search(body)
            if dm:
                try:
                    cn = base64.b64decode(dm.group(1)).decode("utf-8", errors="ignore").strip()
                except Exception:
                    cn = ""
            else:
                cn = re.sub(r"<[^>]+>", "", body).strip()
            if lid and cn and (lid, cn) not in seen:
                seen.add((lid, cn))
                raw_pairs.append((lid, cn))

    if not raw_pairs:
        return {}

    # Detect dynamic video vs torrent category-ID suffix (e.g. '0015' vs '0016',
    # previously '0496' vs '0497') from anchor labels unique to each type.
    video_suffix = torrent_suffix = ""
    for lid, cn in raw_pairs:
        if cn == "国产精品" and len(lid) >= 4:
            video_suffix = lid[-4:]
        elif cn in ("国产专区", "欧美色情") and len(lid) >= 4:
            torrent_suffix = lid[-4:]

    cn_types: Dict[str, List[str]] = {}
    for _cid, info in ALL_ENABLED_CATEGORIES.items():
        cn_types.setdefault(info["cn"], []).append(info.get("content_type", "video"))

    out: Dict[Tuple[str, str], str] = {}
    for lid, cn in raw_pairs:
        if torrent_suffix and torrent_suffix != video_suffix and lid.endswith(torrent_suffix):
            ctype = "torrent"
        elif video_suffix and torrent_suffix != video_suffix and lid.endswith(video_suffix):
            ctype = "video"
        else:
            types = cn_types.get(cn) or ["video"]
            ctype = types[0]
        out.setdefault((cn, ctype), lid)
    return out


def discover_live_category_ids(force_refresh: bool = False) -> Dict[Tuple[str, str], str]:
    """Fetch homepage nav + template JS and resolve current ``(cn, type) -> live_id``."""
    global _LIVE_CAT_MAP, _LIVE_CAT_FETCHED_AT
    now = time.time()
    with _CAT_MAP_LOCK:
        if not force_refresh and _LIVE_CAT_MAP and (now - _LIVE_CAT_FETCHED_AT) < _LIVE_CAT_TTL:
            return dict(_LIVE_CAT_MAP)

    resp = fetch_page(f"{BASE_URL}/")
    if not resp:
        with _CAT_MAP_LOCK:
            return dict(_LIVE_CAT_MAP)

    inner = _decoded_inner_html(getattr(resp, "html_content", "") or "")
    mapping = _parse_nav_links(inner)
    tpl_path = ""
    m_js = _RE_LOAD_TEMPLATE.search(inner)
    if m_js:
        tpl_path = m_js.group(1)
    if tpl_path:
        js_resp = fetch_page(_abs(tpl_path))
        if js_resp:
            js_text = getattr(js_resp, "html_content", "") or ""
            m_b64 = _RE_TEMPLATE_B64.search(js_text)
            if m_b64:
                try:
                    tpl_html = base64.b64decode(m_b64.group(1)).decode("utf-8", errors="replace")
                    mapping = {**mapping, **_parse_nav_links(tpl_html)}
                except Exception:
                    pass

    if mapping:
        with _CAT_MAP_LOCK:
            _LIVE_CAT_MAP = mapping
            _LIVE_CAT_FETCHED_AT = time.time()
    with _CAT_MAP_LOCK:
        return dict(_LIVE_CAT_MAP)


def resolve_live_category_id(category_id: str, force_refresh: bool = False) -> str:
    """Maps a canonical ``categories.py`` ID (or live ID) to the active site ID."""
    cid = str(category_id).strip()
    info = category_info(cid)
    if not info:
        return cid
    cn = str(info.get("cn") or "").strip()
    ctype = str(info.get("content_type") or "video").strip()
    if not cn:
        return cid
    mapping = discover_live_category_ids(force_refresh=force_refresh)
    return mapping.get((cn, ctype)) or mapping.get((cn, "video")) or cid


def _abs(url: Optional[str]) -> str:
    if not url:
        return ""
    u = str(url).strip()
    if not u:
        return ""
    if u.startswith("//"):
        u = "https:" + u
    if u.startswith("/"):
        u = urljoin(BASE_URL, u)
    return u


# ─── Item id / content-type helpers ─────────────────────────────────────────

_RE_VIDEO_URL = re.compile(r"^/video/(\d+)\.html$")
_RE_TORRENT_URL = re.compile(r"^/torrent/(\d+)\.html$")


def parse_item_url(url: str) -> Tuple[Optional[str], Optional[str]]:
    """Returns (source_post_id, content_type) for ``/video.php?id=...``,
    ``/torrent.php?id=...``, or legacy ``/video/{id}.html`` paths."""
    raw = (url or "").strip()
    if not raw:
        return None, None
    parsed = urlparse(raw)
    path = parsed.path or ""
    if path in ("/video.php", "/torrent.php"):
        vid = (parse_qs(parsed.query).get("id") or [""])[0].strip()
        if vid.isdigit():
            return vid, ("torrent" if path == "/torrent.php" else "video")
    m = _RE_VIDEO_URL.match(path)
    if m:
        return m.group(1), "video"
    m = _RE_TORRENT_URL.match(path)
    if m:
        return m.group(1), "torrent"
    return None, None


# ─── Listing scrape ──────────────────────────────────────────────────────────

def _fetch_listing_inner(live_id: str, page_num: int) -> Tuple[str, str]:
    url = f"{BASE_URL}/list.php?id={live_id}&page={max(1, int(page_num))}"
    resp = fetch_page(url)
    if not resp:
        status = getattr(fetch_page, "last_status", None)
        if status in (404, 410):
            return "", url
        raise ListingUnavailable(f"HTTP {status or 'error'} on {url}")
    return _decoded_inner_html(getattr(resp, "html_content", "") or ""), url


def scrape_listing(category_id: str, page_num: int) -> Tuple[List[Dict[str, Any]], Optional[int]]:
    """
    Scrapes one listing page: ``/list.php?id={live_id}&page={page_num}``
    (automatically resolving rotated zone IDs from the homepage nav template).
    Returns (items, detected_max_pages). Items carry listing-level metadata;
    stream/magnet enrichment happens in enrich_detail().
    Category-level filtering is enforced here: non-whitelisted ids yield [].
    """
    category_id = str(category_id).strip()
    if not is_enabled(category_id):
        print(f"    [uxj838238] category {category_id} is unknown on this site. Skipping.")
        return [], None

    info = category_info(category_id)
    live_id = resolve_live_category_id(category_id)
    inner, url = _fetch_listing_inner(live_id, page_num)
    if _is_category_id_error(inner):
        # Site rotated category IDs mid-session or cached map was stale: refresh once.
        refreshed_id = resolve_live_category_id(category_id, force_refresh=True)
        if refreshed_id and refreshed_id != live_id:
            live_id = refreshed_id
            inner, url = _fetch_listing_inner(live_id, page_num)
        if _is_category_id_error(inner):
            raise ListingUnavailable(f"Rotated/invalid category ID {live_id} on {url}")

    payload = _decode_payload_from_inner(inner)
    if not payload:
        # Soft-404 / past end of listing: a definitive end of this listing.
        return [], None

    listing = payload.get("l") or {}
    raw_items = listing.get("a") or []
    p = payload.get("p") or {}
    try:
        total_pages = int(p.get("t") or 0) or None
    except Exception:
        total_pages = None

    cat_cn = str(payload.get("cn") or info.get("cn") or "").strip()
    cat_en = info.get("en") or ""
    # Preserve the canonical category_id so checkpoints and DB filtering remain
    # stable even when uxj.838238.xyz rotates live query IDs.
    cat_id = category_id

    items: List[Dict[str, Any]] = []
    seen_ids = set()
    for raw in raw_items:
        item_url = str(raw.get("url") or "").strip()
        post_id, content_type = parse_item_url(item_url)
        if not post_id or content_type is None:
            continue
        if post_id in seen_ids:
            continue
        seen_ids.add(post_id)
        title = re.sub(r"\s+", " ", str(raw.get("title") or "")).strip()
        if not title:
            continue
        items.append({
            "source_site": SOURCE_SITE,
            "source_post_id": post_id,
            "content_type": content_type,
            "title": title,
            "detail_url": _abs(item_url),
            "thumbnail_url": _abs(raw.get("pic")),
            "category_id": cat_id,
            "category_name_cn": cat_cn,
            "category_name_en": cat_en,
            "category_group": info.get("group", "chinese"),
            "published_at": None,  # site exposes no dates
        })

    return items, total_pages


# ─── Detail enrichment ───────────────────────────────────────────────────────

_RE_BTIH = re.compile(r"urn:btih:([0-9a-fA-F]{40})")
_RE_IMG_SRC = re.compile(r"src=[\"']([^\"']+\.(?:jpg|jpeg|png|webp))[\"']", re.I)
_RE_SRCSET = re.compile(r"srcset=[\"']([^\"']+)[\"']", re.I)


def _extract_screenshots(html_block: str, limit: int = 24) -> List[str]:
    """Extracts absolute screenshot image URLs from torrent thumb HTML blocks."""
    out: List[str] = []
    seen = set()
    for m in _RE_IMG_SRC.finditer(html_block or ""):
        u = _abs(m.group(1))
        if u and u not in seen:
            seen.add(u)
            out.append(u)
        if len(out) >= limit:
            break
    return out


def _probe_hls_resolution(hls_url: str, timeout: int = 25) -> Optional[Tuple[int, int]]:
    """Probes the real rendition resolution of an HLS stream with ffprobe.

    The site serves exactly one rendition per video (verified: play.m3u8 has
    no master variants and zone=2/3 return 'file lost'), so this captures the
    only - and therefore highest - quality available. Direct-to-CDN with a
    browser UA; ffprobe reads the playlist + first segment only. One retry
    absorbs transient CDN hiccups; a probe that fails twice falls back to
    the generic 'HD' label rather than a fake resolution.
    """
    if not hls_url:
        return None
    if not shutil.which("ffprobe"):
        # Missing binary on the host: log loudly instead of silently stamping
        # fallback labels on every video (this is how the fake '720p HD'
        # regression would creep back in).
        print("    [uxj838238] WARNING: ffprobe not found on PATH; quality probing disabled")
        return None
    for attempt in (1, 2):
        try:
            proc = subprocess.run(
                [
                    "ffprobe", "-v", "error",
                    "-user_agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                    "-select_streams", "v:0",
                    "-show_entries", "stream=width,height",
                    "-of", "csv=p=0",
                    "-analyzeduration", "1500000", "-probesize", "1500000",
                    hls_url,
                ],
                capture_output=True, text=True, timeout=timeout,
            )
            line = (proc.stdout or "").strip().splitlines()[0] if proc.stdout else ""
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 2 and parts[0].isdigit() and parts[1].isdigit():
                return int(parts[0]), int(parts[1])
        except Exception as e:
            if attempt == 2:
                print(f"    [uxj838238] ffprobe failed twice for {hls_url[:80]}: {e}")
    return None


def _enrich_video(card: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
    cdn_list = payload.get("cdn") or []
    cdn_endpoints = []
    for c in cdn_list:
        u = _abs(c.get("url"))
        if u:
            cdn_endpoints.append({"name": str(c.get("name") or ""), "url": u})

    hls_url = _abs(payload.get("m3"))
    cover = _abs(payload.get("co")) or card.get("thumbnail_url")

    merged = dict(card)
    merged["full_video_url"] = hls_url or None
    merged["video_mime_type"] = "application/x-mpegURL" if hls_url else None
    merged["thumbnail_url"] = cover
    merged["clean_thumbnail_url"] = cover
    merged["cdn_endpoints"] = cdn_endpoints
    # Real resolution via ffprobe (single-rendition site; fallback 'HD').
    probed = _probe_hls_resolution(hls_url) if hls_url else None
    if probed:
        w, h = probed
        merged["resolution"] = f"{w}x{h}"
        # "p" convention = the smaller dimension (1080p landscape 1920x1080,
        # 1080p portrait 1080x1920 are both "1080p")
        merged["quality_label"] = f"{min(w, h)}p"
        merged["quality_score"] = min(w, h)
    else:
        merged["resolution"] = None
        merged["quality_label"] = "HD"
        merged["quality_score"] = 720
    merged["raw_payload"] = {
        "source": SOURCE_SITE,
        "cdn_count": len(cdn_endpoints),
        "cdn_hosts": sorted({c["url"].split("/")[2] for c in cdn_endpoints if "://" in c}),
        "related": [
            {"url": _abs(r.get("url")), "title": str(r.get("title") or "")}
            for r in (payload.get("l") or {}).get("a") or []
        ][:12],
    }
    return merged


def _enrich_torrent(card: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
    magnet_uri = str(payload.get("tm") or "").strip()
    m_hash = _RE_BTIH.search(magnet_uri)
    size_label = str(payload.get("ts") or "").strip() or None
    try:
        duration_min = int(payload.get("td") or 0) or None
    except Exception:
        duration_min = None
    resolution = str(payload.get("tr") or "").strip() or None
    torrent_file = _abs(payload.get("tt")) or None

    screenshots = _extract_screenshots(str(payload.get("tc") or ""))
    # Poster picture block (tc2) may hold higher-res variants; append unseen ones.
    for m in _RE_SRCSET.finditer(str(payload.get("tc2") or "")):
        for cand in re.split(r"[,\s]+", m.group(1)):
            u = _abs(cand)
            if u and u.lower().endswith((".jpg", ".jpeg", ".png", ".webp")) and u not in screenshots:
                screenshots.append(u)

    if duration_min:
        duration_formatted = f"{duration_min // 60}:{duration_min % 60:02d}" if duration_min >= 60 else f"0:{duration_min:02d}"
    else:
        duration_formatted = None

    merged = dict(card)
    merged["magnet_uri"] = magnet_uri or None
    merged["magnet_hash"] = m_hash.group(1).lower() if m_hash else None
    merged["torrent_file_url"] = torrent_file
    merged["size_label"] = size_label
    merged["resolution"] = resolution
    merged["duration_seconds"] = duration_min * 60 if duration_min else None
    merged["duration_formatted"] = duration_formatted
    merged["screenshots"] = screenshots[:24]
    merged["thumbnail_url"] = card.get("thumbnail_url")
    merged["clean_thumbnail_url"] = card.get("thumbnail_url")
    merged["raw_payload"] = {
        "source": SOURCE_SITE,
        "related": [
            {"url": _abs(r.get("url")), "title": str(r.get("title") or "")}
            for r in (payload.get("l") or {}).get("a") or []
        ][:12],
    }
    return merged


def enrich_detail(card: Dict[str, Any]) -> Dict[str, Any]:
    """Fetches the detail page and merges stream/magnet metadata into the card."""
    url = card.get("detail_url")
    if not url:
        return card
    resp = fetch_page(url)
    if not resp:
        # Anti-bot / transient failure: return the card untouched so the item
        # stays unmarked in the known-ID ledger and is retried later.
        return card
    payload = decode_payload(getattr(resp, "html_content", "") or "")
    if not payload:
        # Definitive soft-404 (content removed / bad id): mark as dead.
        card = dict(card)
        card["dead"] = True
        return card

    content_type = card.get("content_type") or "video"
    try:
        if content_type == "torrent":
            return _enrich_torrent(card, payload)
        return _enrich_video(card, payload)
    except Exception as e:
        print(f"    [uxj838238] enrich error {url}: {e}")
        return card
