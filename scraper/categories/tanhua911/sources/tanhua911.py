"""Source scraper for 911tanhua.com (tanhua911 isolated category under Chinese hub).

Site architecture verified live (2026-12-05):
  - Cloudflare-fronted (zstd + DYNAMIC), passes plain HTTP / curl_cffi chrome124.
  - Listings:
      Page 1: /category/{slug}/
      Page N: /category/{slug}/{N}/   (NOT /page/{N}/ which 404s!)
      IMPORTANT: Custom 404 pages still render 10 recommended `.video-item` cards,
      so non-200 responses MUST never be parsed as listing pages.
  - Cards (div.video-item, 24 per page):
      href="/watch/{slug}/"
      div.poster data-url="/videos/{id}/playback" -> numeric source_post_id
      img data-src="https://new2.adjykj.com/upload_01/upload/..." (AES-128-CBC WebP, no auth_key)
      img data-fallback-src="https://pic.adjykj.com/..." (AES-128-CBC PNG/JPEG)
      duration badge (MM:SS or HH:MM:SS) + .cus-yellow-tag
  - Detail (/watch/{slug}/):
      JSON-LD VideoObject (name, uploadDate, duration ISO-8601; note thumbnailUrl on
      fh-* videos can point to dead expose.eisees.com so prefer data-src / #mse[data-poster])
      #mse[data-video_id, data-poster, data-video_tag_name]
      <video id="player" src="/video/webm/{slug}.webm"> is a 4.49 MB SEO decoy -> IGNORE.
  - Playback API:
      POST /videos/{id}/playback  JSON {} -> data.streams.main (H.264 AES-128 HLS, ~2h auth_key)
      Because auth_key expires in ~2h, we store full_video_url="resolve" and resolve
      fresh HLS playlists on demand via /api/911tanhua/resolve?id=<id>.
"""

from __future__ import annotations

import html as html_mod
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import unquote

from scraper import net as _net
from scraper.categories.listing_errors import ListingUnavailable
from scraper.categories.tanhua911.categories import category_info, is_enabled

BASE_URL = "https://911tanhua.com"
SOURCE_SITE = "tanhua911"
RESOLVE_SENTINEL = "resolve"
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

_RE_CARD_SPLIT = re.compile(r'<div class="video-item"[^>]*>')
_RE_HREF = re.compile(r'href="(/watch/([^/"\']+)/?)"')
_RE_POSTER_ID = re.compile(r'data-url="/videos/(\d+)/playback"')
_RE_DATA_SRC = re.compile(r'data-src="([^"]+)"')
_RE_FALLBACK_SRC = re.compile(r'data-fallback-src="([^"]+)"')
_RE_ALT = re.compile(r'alt="([^"]+)"')
_RE_DURATION = re.compile(r">\s*((?:\d{1,2}:)?\d{1,2}:\d{2})\s*<")
_RE_YELLOW_TAG = re.compile(r'cus-yellow-tag[^"]*">([^<]+)<')
_RE_LINK_TITLE = re.compile(r'href="/watch/[^/"\']+/?">([^<]{2,})</a>')

_RE_JSON_LD = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.S | re.I,
)
_RE_MSE_BLOCK = re.compile(r'<div[^>]+id=["\']mse["\'][^>]*>', re.S | re.I)
_RE_AUTHOR_LINK = re.compile(r'href="/author/([^/"\']+)/"')
_RE_ISO_DUR = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", re.I)


def fetch_page(url: str, timeout: int = 30, retries: int = 3) -> Optional[Any]:
    """Fetch a 911tanhua HTML page via the shared Cloudflare-aware HTTP layer."""
    page = _net.fetch(url, timeout=timeout, retries=retries)
    fetch_page.last_status = page.status if page is not None else None
    if page is not None and page.status == 200 and not page.challenge and not page.error:
        return page
    if page is not None and page.via != "dead-cache" and page.status not in (404, 410):
        reason = "Cloudflare challenge" if page.challenge else f"HTTP {page.status}"
        print(f"    [tanhua911] fetch failed {url[:90]}: {reason}")
    return None


def _abs(url: Optional[str]) -> str:
    if not url:
        return ""
    u = str(url).strip().replace(r"\/", "/")
    if not u:
        return ""
    if u.startswith("//"):
        return "https:" + u
    if u.startswith("/"):
        return BASE_URL.rstrip("/") + u
    return u


def _clean_thumb(url: Optional[str]) -> str:
    """Prefer permanent host URLs without short-lived auth_key query params."""
    u = _abs(url)
    if not u:
        return ""
    # Skip known dead domain exposed in fh-* JSON-LD
    if "expose.eisees.com" in u.lower():
        return ""
    if "pic.adjykj.com/" in u and "?" in u:
        return u.split("?", 1)[0]
    return u


def _parse_duration_str(text: str) -> Optional[int]:
    if not text:
        return None
    parts = [int(p) for p in text.strip().split(":") if p.isdigit()]
    if len(parts) == 2:
        return parts[0] * 60 + parts[1]
    if len(parts) == 3:
        return parts[0] * 3600 + parts[1] * 60 + parts[2]
    return None


def _parse_iso_duration(val: Optional[str]) -> Optional[int]:
    if not val:
        return None
    m = _RE_ISO_DUR.match(str(val).strip())
    if not m:
        return None
    h = int(m.group(1) or 0)
    mins = int(m.group(2) or 0)
    s = int(m.group(3) or 0)
    total = h * 3600 + mins * 60 + s
    return total if total > 0 else None


def _format_duration(seconds: Optional[int]) -> Optional[str]:
    if not seconds or seconds <= 0:
        return None
    mins, secs = divmod(int(seconds), 60)
    if mins >= 60:
        hrs, mins = divmod(mins, 60)
        return f"{hrs}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def verify_playback(post_id: str, detail_url: str, timeout: int = 15) -> bool:
    """Confirm POST /videos/{id}/playback yields a live streams.main playlist."""
    api_url = f"{BASE_URL}/videos/{post_id}/playback"
    headers = {
        "User-Agent": UA,
        "Content-Type": "application/json",
        "Origin": BASE_URL,
        "Referer": detail_url or f"{BASE_URL}/",
        "Accept": "application/json, text/plain, */*",
    }
    proxy_url = (os.environ.get("SCRAPER_PROXY_URL") or "").strip() or None

    try:
        from curl_cffi import requests as cf_requests  # type: ignore

        resp = cf_requests.post(
            api_url,
            data="{}",
            headers=headers,
            impersonate="chrome124",
            timeout=timeout,
            proxies={"http": proxy_url, "https": proxy_url} if proxy_url else None,
        )
        if resp.status_code == 200:
            payload = resp.json()
            data = payload.get("data") or {}
            streams = data.get("streams") or {}
            if payload.get("code") == 200 and streams.get("main"):
                return True
            return False
    except Exception:
        pass

    try:
        import httpx

        with httpx.Client(timeout=timeout, proxy=proxy_url) as client:
            resp = client.post(api_url, content="{}", headers=headers)
            if resp.status_code == 200:
                payload = resp.json()
                data = payload.get("data") or {}
                streams = data.get("streams") or {}
                return bool(payload.get("code") == 200 and streams.get("main"))
    except Exception:
        pass

    return False


def scrape_listing(category_id: str, page_num: int) -> Tuple[List[Dict[str, Any]], Optional[int]]:
    """Scrape one category listing page on 911tanhua.com."""
    slug = str(category_id).strip()
    if not is_enabled(slug):
        print(f"    [tanhua911] category '{slug}' is not enabled. Skipping.")
        return [], None

    info = category_info(slug)
    page_num = max(1, int(page_num))
    url = f"{BASE_URL}/category/{slug}/" if page_num == 1 else f"{BASE_URL}/category/{slug}/{page_num}/"

    resp = fetch_page(url)
    if not resp:
        if getattr(fetch_page, "last_status", None) == 404:
            return [], None
        raise ListingUnavailable(f"HTTP {getattr(fetch_page, 'last_status', 'error')} on {url}")

    page_html = getattr(resp, "html_content", "") or ""
    if len(page_html) < 5000 or 'data-page_key="error_404"' in page_html:
        if 'data-page_key="error_404"' in page_html:
            return [], None
        raise ListingUnavailable(f"malformed listing page {url}")

    if "video-item" not in page_html:
        return [], None

    parts = _RE_CARD_SPLIT.split(page_html)[1:]
    items: List[Dict[str, Any]] = []
    seen_ids = set()

    for raw_block in parts:
        # Trim at the end of this card block (next section/closing list) so matches never spill
        block = raw_block[:3500]
        href_m = _RE_HREF.search(block)
        id_m = _RE_POSTER_ID.search(block)
        if not href_m or not id_m:
            continue

        rel_href, watch_slug = href_m.group(1), href_m.group(2)
        post_id = id_m.group(1)
        if post_id in seen_ids:
            continue

        alt_m = _RE_ALT.search(block)
        lt_m = _RE_LINK_TITLE.search(block)
        raw_title = (alt_m.group(1) if alt_m else "") or (lt_m.group(1) if lt_m else "")
        title = re.sub(r"\s+", " ", html_mod.unescape(raw_title)).strip()
        if not title:
            continue

        seen_ids.add(post_id)

        dsrc_m = _RE_DATA_SRC.search(block)
        fsrc_m = _RE_FALLBACK_SRC.search(block)
        thumb = _clean_thumb(dsrc_m.group(1) if dsrc_m else "") or _clean_thumb(
            fsrc_m.group(1) if fsrc_m else ""
        )

        dur_m = _RE_DURATION.search(block)
        dur_str = dur_m.group(1).strip() if dur_m else None
        dur_secs = _parse_duration_str(dur_str) if dur_str else None
        if dur_secs:
            dur_str = _format_duration(dur_secs)

        ytag_m = _RE_YELLOW_TAG.search(block)
        ytag = html_mod.unescape(ytag_m.group(1)).strip() if ytag_m else ""

        items.append({
            "source_site": SOURCE_SITE,
            "source_post_id": post_id,
            "slug": watch_slug,
            "content_type": "video",
            "title": title,
            "detail_url": _abs(rel_href if rel_href.endswith("/") else rel_href + "/"),
            "thumbnail_url": thumb,
            "clean_thumbnail_url": thumb,
            "duration_seconds": dur_secs,
            "duration_formatted": dur_str,
            "region": str(info.get("cn") or ytag or ""),
            "region_en": str(info.get("en") or ""),
            "category_id": slug,
        })

    linked_pages = [
        int(p) for p in re.findall(rf"/category/{re.escape(slug)}/(\d+)/", page_html)
    ]
    hint_max = int(info.get("max_pages") or 0) or None
    detected_max = max(linked_pages) if linked_pages else hint_max
    if hint_max and detected_max and hint_max > detected_max:
        detected_max = hint_max

    return items, detected_max


def enrich_detail(card: Dict[str, Any]) -> Dict[str, Any]:
    """Enrich a card from /watch/{slug}/ and verify POST /videos/{id}/playback."""
    merged = dict(card)
    detail_url = str(card.get("detail_url") or "").strip()
    if not detail_url:
        merged["dead"] = True
        return merged

    resp = fetch_page(detail_url, timeout=25, retries=2)
    if not resp:
        merged["dead"] = True
        return merged

    page_html = getattr(resp, "html_content", "") or ""
    if 'data-page_key="error_404"' in page_html or len(page_html) < 2000:
        merged["dead"] = True
        return merged

    # 1. Extract #mse metadata attributes
    mse_m = _RE_MSE_BLOCK.search(page_html)
    tags: List[str] = []
    if mse_m:
        mse_tag = mse_m.group(0)
        vid_m = re.search(r'data-video_id="(\d+)"', mse_tag)
        if vid_m and not merged.get("source_post_id"):
            merged["source_post_id"] = vid_m.group(1)

        if not merged.get("thumbnail_url"):
            poster_m = re.search(r'data-poster="([^"]+)"', mse_tag)
            if poster_m:
                poster = _clean_thumb(poster_m.group(1))
                if poster:
                    merged["thumbnail_url"] = poster
                    merged["clean_thumbnail_url"] = poster

        tname_m = re.search(r'data-video_tag_name="([^"]+)"', mse_tag)
        if tname_m:
            tags.extend(t.strip() for t in tname_m.group(1).split(",") if t.strip())

    # 2. Extract JSON-LD VideoObject metadata (uploadDate, fallback duration, keywords)
    for ld_m in _RE_JSON_LD.finditer(page_html):
        raw_ld = ld_m.group(1).strip()
        try:
            obj = json.loads(raw_ld)
        except Exception:
            continue
        if not isinstance(obj, dict) or obj.get("@type") != "VideoObject":
            continue

        if obj.get("uploadDate") and not merged.get("published_at"):
            try:
                iso = str(obj["uploadDate"]).replace("Z", "+00:00")
                dt = datetime.fromisoformat(iso)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                merged["published_at"] = dt.isoformat()
            except Exception:
                pass

        if not merged.get("duration_seconds") and obj.get("duration"):
            dsec = _parse_iso_duration(str(obj["duration"]))
            if dsec:
                merged["duration_seconds"] = dsec
                merged["duration_formatted"] = _format_duration(dsec)

        if obj.get("keywords") and not tags:
            kw_raw = obj["keywords"]
            if isinstance(kw_raw, str):
                tags.extend(k.strip() for k in kw_raw.split(",") if k.strip())
            elif isinstance(kw_raw, list):
                tags.extend(str(k).strip() for k in kw_raw if str(k).strip())

        if not merged.get("title") and obj.get("name"):
            merged["title"] = str(obj["name"]).strip()

    # 3. Author tag (first /author/{name}/ inside main article section if present)
    author_m = _RE_AUTHOR_LINK.search(page_html)
    if author_m:
        author_name = unquote(author_m.group(1)).strip()
        if author_name:
            merged["author"] = author_name
            if author_name not in tags:
                tags.append(author_name)

    if tags:
        merged["tags"] = tags

    post_id = str(merged.get("source_post_id") or "").strip()
    if not post_id:
        merged["dead"] = True
        return merged

    # 4. Confirm live playback via POST /videos/{id}/playback (never use decoy .webm)
    if not verify_playback(post_id, detail_url):
        merged["dead"] = True
        return merged

    merged["full_video_url"] = RESOLVE_SENTINEL
    merged["video_mime_type"] = "application/x-mpegURL"
    if not merged.get("resolution"):
        merged["resolution"] = "1280x720"
    return merged
