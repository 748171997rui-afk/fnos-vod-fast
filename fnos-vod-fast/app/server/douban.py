#!/usr/bin/env python3
"""
Douban Public Hot Catalog (inspired by Summer-Tv DoubanCatalog.java).
Fetches trending movies, TV shows, variety shows, anime, and top-rated titles
from Douban's public search_subjects endpoint with 6-hour in-memory caching.
"""

import json
import ssl
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode
from urllib.request import Request, urlopen


DOUBAN_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE

DOUBAN_CATEGORIES = [
    {"type_id": "db_hot_movie", "type_name": "热门电影", "media": "movie", "tag": "热门"},
    {"type_id": "db_hot_tv",    "type_name": "热门剧集", "media": "tv",    "tag": "热门"},
    {"type_id": "db_variety",   "type_name": "热门综艺", "media": "tv",    "tag": "综艺"},
    {"type_id": "db_anime",     "type_name": "热门动漫", "media": "tv",    "tag": "日本动画"},
    {"type_id": "db_top",       "type_name": "豆瓣高分", "media": "movie", "tag": "豆瓣高分"},
]

_CAT_MAP = {c["type_id"]: c for c in DOUBAN_CATEGORIES}
_CACHE_TTL_SEC = 6 * 3600.0
_CACHE: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
_LOCK = threading.Lock()


def douban_classes() -> List[Dict[str, str]]:
    return [{"type_id": c["type_id"], "type_name": c["type_name"]} for c in DOUBAN_CATEGORIES]


def fetch_douban_page(type_id: str = "", pg: int = 1, page_size: int = 20, timeout: float = 4.5) -> List[Dict[str, Any]]:
    """Return list of dicts: {id, title, cover, rate, type_name}."""
    pg = max(1, int(pg or 1))
    cache_key = f"{type_id or 'home'}|{pg}"
    now = time.time()
    with _LOCK:
        hit = _CACHE.get(cache_key)
        if hit and hit[0] > now:
            return hit[1]

    # Home default (empty type_id): interleave hot movies + hot TV shows
    if not type_id or type_id not in _CAT_MAP:
        movies = _fetch_subjects("movie", "热门", page_size // 2, (pg - 1) * (page_size // 2), "热门电影", timeout)
        tvs = _fetch_subjects("tv", "热门", page_size // 2, (pg - 1) * (page_size // 2), "热门剧集", timeout)
        merged: List[Dict[str, Any]] = []
        for i in range(max(len(movies), len(tvs))):
            if i < len(movies):
                merged.append(movies[i])
            if i < len(tvs):
                merged.append(tvs[i])
        items = merged
    else:
        cat = _CAT_MAP[type_id]
        items = _fetch_subjects(cat["media"], cat["tag"], page_size, (pg - 1) * page_size, cat["type_name"], timeout)

    if items:
        with _LOCK:
            if len(_CACHE) > 256:
                _CACHE.clear()
            _CACHE[cache_key] = (now + _CACHE_TTL_SEC, items)
    return items


def _fetch_subjects(media: str, tag: str, limit: int, start: int, type_name: str, timeout: float) -> List[Dict[str, Any]]:
    params = urlencode(
        {
            "type": media,
            "tag": tag,
            "sort": "recommend",
            "page_limit": limit,
            "page_start": start,
        }
    )
    url = f"https://movie.douban.com/j/search_subjects?{params}"
    req = Request(
        url,
        headers={
            "User-Agent": DOUBAN_UA,
            "Referer": "https://movie.douban.com/explore",
            "Accept": "application/json, text/plain, */*",
        },
        method="GET",
    )
    try:
        with urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
            raw = resp.read(512 * 1024)
            data = json.loads(raw.decode("utf-8", errors="ignore"))
            out: List[Dict[str, Any]] = []
            for s in data.get("subjects", []) or []:
                title = (s.get("title") or "").strip()
                if not title:
                    continue
                rate = str(s.get("rate") or "").strip()
                out.append(
                    {
                        "id": str(s.get("id") or title),
                        "title": title,
                        "cover": (s.get("cover") or "").strip(),
                        "rate": f"豆瓣 {rate}" if rate else type_name,
                        "type_name": type_name,
                    }
                )
            return out
    except Exception:
        return []
