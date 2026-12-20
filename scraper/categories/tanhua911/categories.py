"""Category definitions for 911tanhua.com (isolated under Chinese hub).

All 16 active categories verified live on 911tanhua.com (excluding xiaobao-tanhua,
which returns an empty listing with 0 video cards).
"""

from __future__ import annotations

from typing import Dict, List

TANHUA911_CATEGORIES: Dict[str, Dict[str, object]] = {
    "tanhua-shipin": {"cn": "探花视频", "en": "Tanhua Videos", "max_pages": 735},
    "zipai-toupai": {"cn": "自拍偷拍", "en": "Homemade & Candid", "max_pages": 773},
    "mote-sipai": {"cn": "模特私拍", "en": "Model Shoots", "max_pages": 228},
    "yanzhi-dingshe": {"cn": "颜值盯射", "en": "Pretty Face", "max_pages": 193},
    "wangbao-chigua": {"cn": "网爆吃瓜", "en": "Viral Gossip", "max_pages": 184},
    "jiudian-shexiangtou": {"cn": "酒店摄像头", "en": "Hotel Cam", "max_pages": 177},
    "sm-tiaojiao": {"cn": "SM调教", "en": "BDSM & Training", "max_pages": 167},
    "luoliao": {"cn": "裸聊", "en": "Naked Chat", "max_pages": 158},
    "zhibo-luping": {"cn": "直播录屏", "en": "Live Stream Rec", "max_pages": 155},
    "zhifu-youhuo": {"cn": "制服诱惑", "en": "Uniform Temptation", "max_pages": 137},
    "huisuo-anmo": {"cn": "会所按摩", "en": "Club & Massage", "max_pages": 109},
    "jietou-chaodi": {"cn": "街头抄底", "en": "Street Upskirt", "max_pages": 81},
    "zhongkou-jiqing": {"cn": "重口激情", "en": "Hardcore Passion", "max_pages": 69},
    "jietou-dashan": {"cn": "街头搭讪", "en": "Street Pickup", "max_pages": 59},
    "xingba-tanhua": {"cn": "杏吧探花", "en": "Xingba Tanhua", "max_pages": 40},
    "dingmei-tanhua": {"cn": "顶美探花", "en": "Dingmei Tanhua", "max_pages": 31},
}

DEFAULT_CATEGORIES: List[str] = list(TANHUA911_CATEGORIES.keys())


def category_info(category_id: str) -> Dict[str, object]:
    """Return metadata for a category slug, or {} when unknown."""
    return TANHUA911_CATEGORIES.get(str(category_id).strip(), {})


def is_enabled(category_id: str) -> bool:
    """True if category_id is an enabled 911tanhua.com category slug."""
    return str(category_id).strip() in TANHUA911_CATEGORIES
