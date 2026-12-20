"""Record polishing for 911tanhua (911tanhua.com -> scraper.tanhua911_videos)."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from scraper.categories.tanhua911.translate import translate_to_en

# Hard zero-tolerance underage keyword gate (mirrors studios/chinese policy safety)
_UNDERAGE_BLOCKLIST_RE = re.compile(
    r"未成年|幼女|萝莉|蘿莉|小学生|國中生|初中生",
    re.IGNORECASE,
)


def _quality_from_resolution(resolution: Optional[str]) -> tuple:
    """Map resolution string to (quality_label, quality_score)."""
    if not resolution:
        return "720p", 720
    text = str(resolution).strip().lower()
    m = re.search(r"(\d{3,4})\s*[x×*]\s*(\d{3,4})", text)
    if m:
        p = min(int(m.group(1)), int(m.group(2)))
        if p <= 0:
            return "720p", 720
        return f"{p}p", p
    m2 = re.search(r"(\d{3,4})\s*p", text)
    if m2:
        p = int(m2.group(1))
        return f"{p}p", p
    return "720p", 720


def polish_tanhua911_record(raw_item: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize and polish a scraped 911tanhua item for Supabase upsert."""
    title = re.sub(r"\s+", " ", str(raw_item.get("title") or "")).strip()
    title = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", title).strip()
    detail_url = str(raw_item.get("detail_url") or "").strip()
    post_id = str(raw_item.get("source_post_id") or "").strip()
    if not title or not detail_url or not post_id:
        raise ValueError("missing title, detail_url, or source_post_id")

    if _UNDERAGE_BLOCKLIST_RE.search(title):
        raise ValueError("blocked by underage content policy")

    title_en = None
    try:
        en = translate_to_en(title)
        if en:
            title_en = en
    except Exception:
        title_en = None

    resolution = raw_item.get("resolution") or "1280x720"
    quality_label, quality_score = _quality_from_resolution(resolution)

    cat_slug = str(
        raw_item.get("category_id")
        or (raw_item.get("raw_payload") or {}).get("category_id")
        or ""
    ).strip().lower()
    categories: List[str] = ["tanhua911"]
    if cat_slug and cat_slug != "tanhua911":
        categories.append(cat_slug)

    tags: List[str] = []
    seen_tags = set()
    for t in raw_item.get("tags") or []:
        ts = re.sub(r"\s+", " ", str(t or "")).strip()
        if ts and ts.lower() not in seen_tags and len(ts) <= 40:
            seen_tags.add(ts.lower())
            tags.append(ts)

    thumb = (raw_item.get("thumbnail_url") or "").strip() or None
    payload: Dict[str, Any] = {}
    if raw_item.get("author"):
        payload["author"] = str(raw_item["author"]).strip()

    return {
        "source_site": "tanhua911",
        "source_post_id": post_id,
        "content_type": "video",
        "title": title,
        "title_en": title_en,
        "slug": (str(raw_item.get("slug") or "").strip() or None),
        "detail_url": detail_url,
        "full_video_url": raw_item.get("full_video_url") or "resolve",
        "video_mime_type": "application/x-mpegURL",
        "thumbnail_url": thumb,
        "clean_thumbnail_url": thumb,
        "quality_label": quality_label,
        "quality_score": quality_score,
        "duration_seconds": raw_item.get("duration_seconds"),
        "duration_formatted": raw_item.get("duration_formatted"),
        "region": raw_item.get("region") or None,
        "region_en": raw_item.get("region_en") or None,
        "resolution": resolution,
        "categories": categories,
        "tags": tags,
        "status": "active",
        "published_at": raw_item.get("published_at"),
        "raw_payload": payload,
    }
