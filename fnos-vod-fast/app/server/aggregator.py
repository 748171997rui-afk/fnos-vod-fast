#!/usr/bin/env python3
"""
Background 1080P Source Scanner & Real-time Super-CMS Aggregator Gateway.

1. Background Scanner:
   Periodically queries each enabled CMS source, samples recent videos, probes their
   m3u8/mp4 streams via StreamProbe (real SPS resolution + ad check + latency), and
   updates SQLite quality scores & tiered circuit breaker.
2. Live Super-CMS API (/api/cms):
   - ?ac=list / ?wd=<keyword>: concurrently searches healthy sources sorted by score.
   - ?ac=detail&ids=<encoded_id>: concurrently probes candidate lines in WARM mode,
     strictly filters for true >=1080P (or 720P fallback if enabled), pre-warms segment 0
     into NAS RAM, and rewrites play URLs to NAS /proxy/m3u8 (ad-free + warm first segment).
3. TVBox Config Generator (/api/tvbox.json):
   Outputs the Super-CMS "极速1080P聚合优选" source at #1, followed by all screened
   healthy individual sources.
"""

import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import json
import re
import ssl
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlencode, urljoin, urlparse
from urllib.request import Request, urlopen

from db import PRESET_SOURCES, Store, extract_root_domain
from discoverer import discover_from_github_recent, discover_from_remote_urls, discover_from_zoo
from douban import douban_classes, fetch_douban_page
from hls_filter import filter_playlist, is_master_playlist, select_best_variant
from stream_probe import DEFAULT_UA, ProbeResult, http_fetch_bytes, is_direct_stream_url, is_hls_url, probe_url
from warm_cache import WARM_CACHE


_ADULT_CONTENT_KEYWORDS = (
    "伦理", "福利", "成人", "情色", "三级", "理论", "午夜", "色情", "18+", "里番", "无码", "有码",
    "麻豆", "偷拍", "自拍", "乱伦", "丝袜", "制服", "激情", "诱惑", "女优", "禁片", "写真",
    "街拍", "草榴", "香蕉", "黄瓜", "抖阴", "快猫", "杏吧", "番号", "肉番", "中文字幕av",
    "日本av", "国产av", "欧美av", "av解说", "porn", "hentai", "nsfw", "18x", "jav",
    "黑料", "heiliao", "吃瓜", "jkun", "hsck", "sezy", "caoliu",
    "155api", "155资源", "玉兔", "apiyutu", "辣椒", "apilj", "乐播", "lebo",
    "人妻", "少妇", "熟女", "巨乳", "中出", "潮吹", "无修正", "国产自拍", "日韩无码",
    "jingpinx", "msnii", "美少女", "桃花资源", "thzy", "小鸡资源", "xiaojizy",
    "滴滴资源", "didizy", "大地资源", "dadizy", "色猫", "semao",
)


_JUNK_SITE_KEYWORDS = ("明星mv", "明星┃mv", "mv_vod", "音乐mv", "music_mv", "ktv_vod")


def is_junk_non_vod_site(name: str = "", url: str = "") -> bool:
    low = re.sub(r"\s+", "", f"{name} {url}".lower())
    return any(jk in low for jk in _JUNK_SITE_KEYWORDS)


def _is_evening_peak_now() -> bool:
    now = datetime.now()
    hm = now.hour * 60 + now.minute
    return (19 * 60 + 30) <= hm <= (23 * 60)


def is_adult_content(title: str = "", type_name: str = "", url: str = "") -> bool:
    low = f"{title} {type_name} {url}".lower()
    return any(kw in low for kw in _ADULT_CONTENT_KEYWORDS)


def fix_pic_url(pic: str, api_url: str) -> str:
    p = (pic or "").strip()
    if not p:
        return ""
    if p.startswith("mac://"):
        p = "https://" + p[len("mac://") :]
    elif p.startswith("//"):
        p = "https:" + p
    elif not p.startswith(("http://", "https://")):
        p = urljoin(api_url, p)
    return p


_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE


def _cms_request(api_url: str, params: Dict[str, Any], headers: Optional[Dict[str, str]] = None, timeout: float = 4.5) -> Optional[Dict[str, Any]]:
    sep = "&" if "?" in api_url else "?"
    url = f"{api_url}{sep}{urlencode(params)}"
    hdrs = {"User-Agent": DEFAULT_UA, "Accept": "application/json, text/plain, */*"}
    if headers:
        hdrs.update(headers)
    req = Request(url, headers=hdrs, method="GET")
    try:
        with urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
            raw = resp.read(2 * 1024 * 1024)
            text = raw.decode("utf-8", errors="ignore").lstrip("\ufeff").strip()
            return json.loads(text)
    except Exception:
        return None


_BAD_BACKUP_EP_WORDS = ("预告", "花絮", "彩蛋", "先导", "片花", "抢先", "枪版", "trailer", "preview")
_BAD_BACKUP_EP_ASCII_RE = re.compile(r"(?:^|[^a-z0-9])(tc|ts|cam)(?:$|[^a-z0-9])", re.IGNORECASE)


def _normalize_ep_key(ep_name: str, total_eps: int) -> Optional[str]:
    """Strictly normalize an episode label for safe failover matching.
    Returns None for trailers/CAM/preview clips so they are never used as backups.
    """
    raw = (ep_name or "").strip()
    low = re.sub(r"\s+", "", raw.lower())
    if any(w in low for w in _BAD_BACKUP_EP_WORDS):
        return None
    if _BAD_BACKUP_EP_ASCII_RE.search(raw):
        return None
    if total_eps == 1:
        return "__single_movie__"
    # Date-based variety show episode (e.g. 20261201)
    m_date = re.search(r"(20\d{6})", low)
    if m_date:
        return f"date:{m_date.group(1)}"
    # Standard numbered episode: 第01集 / 第1话 / 第3期 / EP01 / E1 / 01
    m_ep = (
        re.search(r"第\s*0*(\d+)\s*[集话期回]", low)
        or re.search(r"(?:^|[^a-z])(?:ep|e)0*(\d+)(?:$|[^0-9])", low)
        or re.fullmatch(r"0*(\d+)", low)
    )
    if m_ep:
        return f"ep:{int(m_ep.group(1))}"
    return f"raw:{low}" if low else None


def register_strict_backups(ranked_lines: List[Tuple[Any, ...]]) -> None:
    """Register server-side failover backups ONLY when title AND episode match strictly (no blind index fallback)."""
    if len(ranked_lines) < 2:
        return
    norm_maps: List[Dict[str, str]] = []
    for rl in ranked_lines:
        eps = rl[6]
        ep_map: Dict[str, str] = {}
        n_eps = len(eps)
        for en, eu in eps:
            if not is_hls_url(eu):
                continue
            ek = _normalize_ep_key(en, n_eps)
            if ek and ek not in ep_map:
                ep_map[ek] = eu
        norm_maps.append(ep_map)

    for li, rl in enumerate(ranked_lines):
        eps_i = rl[6]
        toks_i = rl[7]
        title_i = rl[8]
        n_i = len(eps_i)
        if not title_i:
            continue
        for idx_ep, (en, eu) in enumerate(eps_i):
            tok_ep = toks_i[idx_ep]
            if not tok_ep:
                continue
            ek = _normalize_ep_key(en, n_i)
            if not ek:
                continue
            backups: List[Tuple[str, str]] = []
            for lj, other_rl in enumerate(ranked_lines):
                if lj == li:
                    continue
                # Strict title equality: fuzzy-matched titles never cross-failover!
                if other_rl[8] != title_i:
                    continue
                # Single-movie never pairs with multi-episode series
                if (n_i == 1) != (len(other_rl[6]) == 1):
                    continue
                b_url = norm_maps[lj].get(ek)
                if b_url and b_url != eu:
                    backups.append((b_url, other_rl[4]["key"]))
                if len(backups) >= 3:
                    break
            if backups:
                WARM_CACHE.set_backup_urls(tok_ep, backups)


def parse_cms_play_lines(vod_play_from: str, vod_play_url: str) -> List[Tuple[str, List[Tuple[str, str]]]]:
    """Parse MacCMS vod_play_from ('line1$$$line2') and vod_play_url ('ep1$url1#ep2$url2$$$...')."""
    flags = [f.strip() for f in (vod_play_from or "").split("$$$") if f.strip()]
    groups = [g.strip() for g in (vod_play_url or "").split("$$$") if g.strip()]
    out: List[Tuple[str, List[Tuple[str, str]]]] = []
    for i, grp in enumerate(groups):
        flag = flags[i] if i < len(flags) else f"线路{i + 1}"
        eps: List[Tuple[str, str]] = []
        for item in grp.split("#"):
            item = item.strip()
            if not item:
                continue
            if "$" in item:
                ep_name, ep_url = item.split("$", 1)
            else:
                ep_name, ep_url = "正片", item
            ep_url = ep_url.strip()
            if ep_url:
                eps.append((ep_name.strip() or "正片", ep_url))
        if eps:
            out.append((flag, eps))
    # Prefer direct m3u8/mp4 lines first
    out.sort(key=lambda x: (0 if is_direct_stream_url(x[1][0][1]) else 1))
    return out


def _quality_passes(q_tier: str, strict_1080p: bool) -> bool:
    if q_tier in ("4K", "1080P"):
        return True
    if not strict_1080p and q_tier == "720P":
        return True
    return False


class VodAggregator:
    def __init__(self, store: Store):
        self.store = store
        self._scan_lock = threading.Lock()
        self._scanning = False
        self._discover_lock = threading.Lock()
        self._discovering = False
        self.discover_message = ""
        self._class_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._detail_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._search_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._douban_candidates_cache: Dict[str, Tuple[float, List[Tuple[Dict[str, Any], Dict[str, Any]]]]] = {}
        self._gh_page_cursor = 1
        self._stop_event = threading.Event()
        self._scheduler_thread: Optional[threading.Thread] = None
        self._prewarm_thread: Optional[threading.Thread] = None
        self._lan_accel = None
        self._nightly_lock = threading.Lock()
        self._nightly_running = False

    def set_lan_accel(self, lan_accel) -> None:
        self._lan_accel = lan_accel

    @property
    def is_scanning(self) -> bool:
        return self._scanning or self._discovering

    def start_scheduler(self) -> None:
        if not (self._scheduler_thread and self._scheduler_thread.is_alive()):
            self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True, name="vod-scanner")
            self._scheduler_thread.start()
        if not (self._prewarm_thread and self._prewarm_thread.is_alive()):
            self._prewarm_thread = threading.Thread(target=self._prewarm_loop, daemon=True, name="vod-prewarmer")
            self._prewarm_thread.start()

    def _prewarm_loop(self) -> None:
        """NAS background pre-warmer: pre-fetch Douban 5 tabs + resolve Top 8 hot titles + warm Top 3 streams."""
        if self._stop_event.wait(3.0):
            return
        while not self._stop_event.is_set():
            try:
                settings = self.store.get_settings()
                if settings.get("enable_douban_home", True):
                    self._run_douban_prewarm()
            except Exception:
                pass
            if self._stop_event.wait(3 * 3600.0):
                return

    def _run_douban_prewarm(self) -> None:
        t0 = time.time()
        home_items = fetch_douban_page("", pg=1, page_size=20, timeout=5.0)
        for cat in douban_classes():
            if self._stop_event.is_set():
                return
            fetch_douban_page(cat["type_id"], pg=1, page_size=20, timeout=4.5)

        if not home_items:
            return

        settings = self.store.get_settings()
        top_limit = max(1, int(settings.get("top_fast_limit", 8) or 8))
        sources = self._healthy_sources("")[: min(6, top_limit)]
        if not sources:
            return

        resolved_cnt = 0
        warmed_cnt = 0
        for idx, it in enumerate(home_items[:8]):
            if self._stop_event.is_set():
                return
            title = it["title"]
            norm_t = re.sub(r"\W+", "", title.lower())
            cands = self._search_candidates_by_title(title, norm_t, sources, timeout=2.5)
            if cands:
                self._douban_candidates_cache[norm_t] = (time.time() + 3 * 3600.0, cands)
                resolved_cnt += 1
                # Pre-warm M3U8 + Seg0 + Seg1 + Seg2 for Top 3 hottest home titles into NAS RAM!
                if idx < 3 and settings.get("enable_warm_first_seg", True):
                    # Pick fastest source candidate
                    cands_sorted = sorted(cands, key=lambda x: (-float(x[0].get("avg_speed_kbps") or 0), -float(x[0].get("score") or 0)))
                    s_best, item_best = cands_sorted[0]
                    lines = parse_cms_play_lines(item_best.get("vod_play_from", ""), item_best.get("vod_play_url", ""))
                    for _fl, eps in lines[:1]:
                        if is_direct_stream_url(eps[0][1]):
                            pr = probe_url(
                                eps[0][1],
                                source_key=s_best["key"],
                                headers=s_best.get("headers"),
                                mode="warm",
                                enable_ad_filter=bool(settings.get("enable_ad_filter", True)),
                                min_vod_duration_sec=int(settings.get("min_vod_duration_sec", 90)),
                                timeout=4.5,
                            )
                            if pr.playable:
                                warmed_cnt += 1
                            break

        self.store.add_log(
            "prewarm",
            "NAS预热引擎",
            "ready_1080p",
            f"首页预热完成（耗时 {time.time()-t0:.1f}s）：豆瓣5频道已缓存，预解析热片 {resolved_cnt}/8 部，首3片热缓存 {warmed_cnt} 部",
        )

    def _search_candidates_by_title(
        self, title: str, norm_title: str, sources: List[Dict[str, Any]], timeout: float = 2.4
    ) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
        candidates: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        pool = ThreadPoolExecutor(max_workers=min(6, max(1, len(sources))))
        try:
            futs = []
            for os_src in sources:
                def _fetch_same(s=os_src):
                    sd = _cms_request(s["api_url"], {"ac": "detail", "wd": title}, headers=s.get("headers"), timeout=timeout)
                    if not sd or not isinstance(sd.get("list"), list):
                        return s, None
                    best = None
                    for it in sd["list"][:6]:
                        cand_t = (it.get("vod_name") or "").strip()
                        if cand_t.lower() == title.strip().lower() or re.sub(r"\W+", "", cand_t.lower()) == norm_title:
                            return s, it
                        if best is None and norm_title and norm_title in re.sub(r"\W+", "", cand_t.lower()):
                            best = it
                    return s, best
                futs.append(pool.submit(_fetch_same))
            try:
                for f in as_completed(futs, timeout=timeout + 0.3):
                    try:
                        s_obj, item = f.result()
                        if item:
                            candidates.append((s_obj, item))
                    except Exception:
                        pass
            except Exception:
                pass
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        return candidates

    def stop_scheduler(self) -> None:
        self._stop_event.set()

    def prewarm_douban_movies_to_disk(
        self, max_movies: Optional[int] = None, max_segments_per_movie: int = 1200
    ) -> Dict[str, Any]:
        """Idle-hour (03:00 AM or manual) full-movie pre-download of Douban hot movies into /vol2 disk cache."""
        if self._lan_accel is None:
            return {"ok": False, "reason": "lan_accel_unavailable", "movies": []}
        if not self._nightly_lock.acquire(blocking=False):
            return {"ok": False, "reason": "already_running", "movies": []}
        self._nightly_running = True
        results: List[Dict[str, Any]] = []
        try:
            settings = self.store.get_settings()
            if not settings.get("enable_full_disk_cache", True):
                return {"ok": False, "reason": "disk_cache_disabled", "movies": []}
            enable_ad = bool(settings.get("enable_ad_filter", True))
            count = max(1, min(5, int(max_movies if max_movies is not None else (settings.get("nightly_movie_count", 2) or 2))))
            top_limit = max(1, int(settings.get("top_fast_limit", 8) or 8))
            sources = self._healthy_sources("")[: min(6, top_limit)]
            if not sources:
                self.store.add_log("prewarm", "凌晨电影预存", "failed", "无可用极速源，跳过热片预存")
                return {"ok": False, "reason": "no_sources", "movies": []}

            movies = fetch_douban_page("db_hot_movie", pg=1, page_size=10, timeout=6.0)
            if not movies:
                movies = fetch_douban_page("", pg=1, page_size=10, timeout=6.0)
            if not movies:
                self.store.add_log("prewarm", "凌晨电影预存", "failed", "豆瓣热门电影列表拉取失败")
                return {"ok": False, "reason": "no_douban_movies", "movies": []}

            self.store.add_log("prewarm", "凌晨电影预存", "info", f"开始将豆瓣热门前 {count} 部电影全片预存至 /vol2 紫盘...")
            cached_cnt = 0
            for it in movies:
                if cached_cnt >= count or self._stop_event.is_set():
                    break
                title = (it.get("title") or "").strip()
                if not title:
                    continue
                norm_t = re.sub(r"\W+", "", title.lower())
                pre = self._douban_candidates_cache.get(norm_t)
                if pre and pre[0] > time.time():
                    cands = list(pre[1])
                else:
                    cands = self._search_candidates_by_title(title, norm_t, sources, timeout=3.0)
                    if cands:
                        self._douban_candidates_cache[norm_t] = (time.time() + 6 * 3600.0, cands)
                if not cands:
                    continue

                cands_sorted = sorted(
                    cands,
                    key=lambda x: (-float(x[0].get("avg_speed_kbps") or 0), -float(x[0].get("score") or 0)),
                )
                picked = None
                for s_best, item_best in cands_sorted:
                    lines = parse_cms_play_lines(item_best.get("vod_play_from", ""), item_best.get("vod_play_url", ""))
                    for _fl, eps in lines[:1]:
                        if eps and is_hls_url(eps[0][1]):
                            picked = (s_best, eps[0][1])
                            break
                    if picked:
                        break
                if not picked:
                    continue

                s_best, raw_url = picked
                fetched = http_fetch_bytes(raw_url, headers=s_best.get("headers"), max_bytes=512 * 1024, timeout=6.0)
                if not fetched:
                    continue
                media_url, ct, raw_bytes = fetched
                raw_text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
                if is_master_playlist(raw_text):
                    sub_url = select_best_variant(raw_text, media_url, prefer_1080p=True)
                    if sub_url:
                        sub = http_fetch_bytes(sub_url, headers=s_best.get("headers"), max_bytes=512 * 1024, timeout=6.0)
                        if sub:
                            media_url, ct, raw_bytes = sub
                            raw_text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
                if "#EXTM3U" not in raw_text or "#EXTINF" not in raw_text:
                    continue

                WARM_CACHE.put_warmed(raw_url, ct or "application/vnd.apple.mpegurl", raw_bytes, keep_on_read=True, final_url=media_url)
                res = filter_playlist(raw_text, media_url, source_key=s_best["key"], enable_filter=enable_ad)
                if not res.seg_urls:
                    continue

                # Deterministic token matches _rewrite_play_url() so TV hits /vol2 cache at 0ms!
                token = WARM_CACHE.register_token(raw_url, source_key=s_best["key"], ttl_sec=24 * 3600.0)
                t_start = time.time()
                dl_cnt, target_n = self._lan_accel.cache_full_stream_idle(
                    stream_id=token,
                    seg_urls=res.seg_urls,
                    key_urls=res.key_urls,
                    source_key=s_best["key"],
                    headers=s_best.get("headers"),
                    stop_event=self._stop_event,
                    max_segments=max_segments_per_movie,
                )
                elapsed = time.time() - t_start
                cached_cnt += 1
                results.append(
                    {
                        "title": title,
                        "source": s_best["name"],
                        "token": token,
                        "downloaded": dl_cnt,
                        "total_segments": target_n,
                        "elapsed_sec": round(elapsed, 1),
                    }
                )
                self.store.add_log(
                    "prewarm",
                    "凌晨电影预存",
                    "ready_1080p",
                    f"《{title}》已预存至 /vol2（源:{s_best['name']}，新下 {dl_cnt}/{target_n} 片，耗时 {elapsed:.1f}s）",
                )

            return {"ok": True, "movies": results}
        finally:
            self._nightly_running = False
            self._nightly_lock.release()

    def _scheduler_loop(self) -> None:
        """Run daily 02:00 AM full scan, 03:00 AM Douban Top-2 full-movie disk pre-cache, and 20:30 evening-peak recheck."""
        while not self._stop_event.is_set():
            settings = self.store.get_settings()
            full_hour = int(settings.get("daily_scan_hour", 2) or 2) % 24
            now = datetime.now()

            next_full = now.replace(hour=full_hour, minute=0, second=0, microsecond=0)
            if next_full <= now:
                next_full += timedelta(days=1)

            next_peak = now.replace(hour=20, minute=30, second=0, microsecond=0)
            if next_peak <= now:
                next_peak += timedelta(days=1)

            candidates_sched: List[Tuple[datetime, str, str]] = [
                (next_full, "full", "每日凌晨全量测速"),
                (next_peak, "peak", "晚高峰 Top15 带宽复测"),
            ]
            if settings.get("enable_nightly_movie_cache", True) and settings.get("enable_full_disk_cache", True):
                next_nightly = now.replace(hour=3, minute=0, second=0, microsecond=0)
                if next_nightly <= now:
                    next_nightly += timedelta(days=1)
                candidates_sched.append((next_nightly, "nightly_cache", "凌晨3点豆瓣热片紫盘预存"))

            candidates_sched.sort(key=lambda x: x[0])
            next_run, kind, label = candidates_sched[0]

            wait_sec = max(10.0, (next_run - now).total_seconds())
            self.store.add_log(
                "scheduler",
                "定时巡检",
                "info",
                f"下次任务（{label}）：{next_run.strftime('%Y-%m-%d %H:%M:%S')}",
            )
            if self._stop_event.wait(wait_sec):
                return
            try:
                self.store.add_log("scheduler", "定时巡检", "info", f"开始执行 {label}")
                if kind == "nightly_cache":
                    self.prewarm_douban_movies_to_disk()
                else:
                    if kind == "full":
                        self.sync_remote_subscriptions()
                    self.recheck_top_and_promote()
            except Exception as exc:
                self.store.add_log("scheduler", "定时巡检", "failed", f"定时巡检异常: {exc}")

    def sync_remote_subscriptions(self) -> Dict[str, Any]:
        """v2.4: Daily/manual sync from curated community pure-CMS feeds + user custom remote_sub_urls."""
        settings = self.store.get_settings()
        custom_urls = settings.get("remote_sub_urls") or []
        if isinstance(custom_urls, str):
            custom_urls = [ln.strip() for ln in custom_urls.splitlines() if ln.strip()]
        res = discover_from_remote_urls(custom_urls, include_community_feeds=True, max_sources=150)
        existing_urls = {s["api_url"].strip().rstrip("/").lower() for s in self.store.list_sources()}
        added = 0
        for s in res.get("sources") or []:
            if is_adult_content(s.get("name", ""), "", s.get("api_url", "")) or is_junk_non_vod_site(s.get("name", ""), s.get("api_url", "")):
                continue
            norm_u = (s.get("api_url") or "").strip().rstrip("/").lower()
            if not norm_u or norm_u in existing_urls:
                continue
            existing_urls.add(norm_u)
            self.store.upsert_source(s["key"], s["name"], s["api_url"], s.get("headers") or {})
            added += 1
        self.store.add_log(
            "discover",
            "远程订阅同步",
            "ready_1080p" if added > 0 else "info",
            f"远程订阅同步完成（自定义 {len(custom_urls)} 条 + 社区纯CMS清单）：新增 {added} 个不重复候补源",
        )
        return {"ok": True, "added": added, "custom_urls": len(custom_urls)}

    def fill_pool_to_100(self, target_pool: int = 100) -> int:
        """
        Crawl deduplicated CMS sources from Presets (31) -> zoo.ink -> GitHub (paginated)
        until total deduplicated sources in DB reaches `target_pool` (100).
        Returns number of newly added sources.
        """
        existing_urls = {s["api_url"].lower() for s in self.store.list_sources()}
        added = 0

        def _ingest(items: List[Dict[str, Any]]) -> int:
            nonlocal added
            cnt = 0
            for s in items:
                if len(existing_urls) >= target_pool:
                    break
                if is_adult_content(s.get("name", ""), "", s.get("api_url", "")):
                    continue
                u_low = s["api_url"].lower()
                if u_low in existing_urls:
                    continue
                existing_urls.add(u_low)
                self.store.upsert_source(s["key"], s["name"], s["api_url"], s.get("headers") or {})
                added += 1
                cnt += 1
            return cnt

        # 1. Curated 31 presets
        if len(existing_urls) < target_pool:
            self.discover_message = f"正在填充候选池（{len(existing_urls)}/{target_pool}）：导入 31 个精选内置源..."
            _ingest(list(PRESET_SOURCES))

        # 2. zoo.ink
        if len(existing_urls) < target_pool:
            self.discover_message = f"正在填充候选池（{len(existing_urls)}/{target_pool}）：抓取 zoo.ink/tvbox.html..."
            self.store.add_log("pool", "海选抓取", "info", self.discover_message)
            zres = discover_from_zoo()
            if zres.get("ok"):
                _ingest(zres.get("sources", []))

        # 3. GitHub recent 6-month paginated crawl until pool reaches target_pool (max 4 pages per refill)
        for _ in range(4):
            if len(existing_urls) >= target_pool:
                break
            page = self._gh_page_cursor
            self._gh_page_cursor = (self._gh_page_cursor % 6) + 1
            need = max(20, target_pool - len(existing_urls))
            self.discover_message = f"正在填充候选池（{len(existing_urls)}/{target_pool}）：抓取 GitHub 近半年第 {page} 页..."
            self.store.add_log("pool", "海选抓取", "info", self.discover_message)
            gres = discover_from_github_recent(days=180, max_sources=need, page=page)
            if not gres.get("ok") or not gres.get("sources"):
                break
            got = _ingest(gres.get("sources", []))
            if got == 0:
                continue

        self.store.add_log(
            "pool",
            "海选抓取",
            "info",
            f"候选池填充完成：新增 {added} 条去重源，当前池总量 {len(existing_urls)} 条",
        )
        return added

    def initialize_100_pool_and_rank(self) -> List[Dict[str, Any]]:
        """
        First-run / Full League Init:
        1. Fill deduplicated pool to 100 sources.
        2. Benchmark all 100 sources concurrently (eliminating dead/slow ones).
        3. Top 8 fastest true-1080P become active主力, #9+ stay as 候补梯队.
        """
        if not self._scan_lock.acquire(blocking=False):
            return self.store.list_sources()
        self._scanning = True
        try:
            self.fill_pool_to_100(target_pool=100)
            all_srcs = [s for s in self.store.list_sources() if s["enabled"]]
            self.discover_message = f"已凑齐 {len(all_srcs)} 条去重源，正在并发海选测速并排出主力 Top 8 + 候补梯队..."
            self.store.add_log("league", "100源海选", "info", self.discover_message)

            batch_size = 6
            done_cnt = 0
            for i in range(0, len(all_srcs), batch_size):
                batch = all_srcs[i : i + batch_size]
                with ThreadPoolExecutor(max_workers=batch_size, thread_name_prefix="init100") as pool:
                    futs = [pool.submit(self.probe_single_source, s, True, True) for s in batch]
                    for f in as_completed(futs):
                        done_cnt += 1
                        try:
                            f.result()
                        except Exception:
                            pass
                self.discover_message = f"100源海选测速进度：{done_cnt}/{len(all_srcs)}（已达标真1080P：{self.store.count_ready_1080p()} 个）"

            ready = self.store.count_ready_1080p()
            top_n = max(1, int(self.store.get_settings().get("top_fast_limit", 8) or 8))
            bench_cnt = max(0, ready - top_n)
            self.discover_message = f"100源海选完成：主力 Top {min(ready, top_n)} 已就位，候补梯队 {bench_cnt} 个"
            self.store.add_log("league", "100源海选", "ready_1080p", self.discover_message)
            return self.store.list_sources()
        finally:
            self._scanning = False
            self._scan_lock.release()

    def recheck_top_and_promote(self) -> List[Dict[str, Any]]:
        """
        Subsequent League Maintenance:
        1. Re-test ONLY the current Top 8 active sources.
        2. Any Top 8 source that fails or drops below min_speed_kbps is eliminated.
        3. Promote & test bench candidates (#9+ / pending) one batch at a time until Top 8 is full.
        4. If bench runs out and still < 8 active sources, automatically refill pool and continue promoting!
        """
        if not self._scan_lock.acquire(blocking=False):
            return self.store.list_sources()
        self._scanning = True
        try:
            settings = self.store.get_settings()
            top_n = max(1, int(settings.get("top_fast_limit", 15) or 15))
            ok_statuses = ("ready_1080p",) if settings.get("strict_1080p", True) else ("ready_1080p", "ready_720p")

            all_enabled = [s for s in self.store.list_sources() if s["enabled"]]
            ready_now = [s for s in all_enabled if s["status"] in ok_statuses]

            # If we have no active sources yet, run initial 100-pool fill first
            if not ready_now and len(all_enabled) < top_n:
                self.fill_pool_to_100(target_pool=100)
                all_enabled = [s for s in self.store.list_sources() if s["enabled"]]

            # Step 1: Test ONLY current Top N active sources
            top_active = ready_now[:top_n]
            tested_keys = set()
            if top_active:
                self.discover_message = f"正在复测当前主力前 {len(top_active)} 名（不达标将淘汰并由候补递补）..."
                self.store.add_log("league", "主力复测", "info", self.discover_message)
                with ThreadPoolExecutor(max_workers=6, thread_name_prefix="topN-check") as pool:
                    futs = [pool.submit(self.probe_single_source, s, True, True) for s in top_active]
                    for s in top_active:
                        tested_keys.add(s["key"])
                    for f in as_completed(futs):
                        try:
                            f.result()
                        except Exception:
                            pass

            # Step 2: Promote from bench until we have `top_n` distinct-domain verified passing active sources
            for refill_round in range(3):
                while True:
                    cur_ready = [s for s in self.store.list_sources() if s["enabled"] and s["status"] in ok_statuses]
                    seen_roots = set()
                    verified_active = []
                    for s in cur_ready:
                        if s["key"] not in tested_keys:
                            continue
                        rd = extract_root_domain(s.get("api_url", "")) or s["key"]
                        if rd not in seen_roots:
                            seen_roots.add(rd)
                            verified_active.append(s)
                    if len(verified_active) >= top_n:
                        break

                    # Pick untested bench candidates (including cooled-down failed/low_res so recovered hubs return!)
                    bench = [
                        s for s in self.store.list_sources()
                        if s["enabled"] and not s["is_circuit_open"] and s["key"] not in tested_keys
                    ]
                    bench.sort(
                        key=lambda s: (
                            0 if s["status"] in ok_statuses else (1 if s["status"] == "pending" else 2),
                            -s["score"],
                        )
                    )
                    if not bench:
                        break

                    need = top_n - len(verified_active)
                    batch = bench[: min(max(need, 4), 6)]
                    self.discover_message = f"主力缺 {need} 名，正在测试 {len(batch)} 个候补源递补..."
                    self.store.add_log("league", "候补递补", "info", self.discover_message)
                    with ThreadPoolExecutor(max_workers=len(batch), thread_name_prefix="bench-promo") as pool:
                        futs = [pool.submit(self.probe_single_source, s, True, True) for s in batch]
                        for s in batch:
                            tested_keys.add(s["key"])
                        for f in as_completed(futs):
                            try:
                                f.result()
                            except Exception:
                                pass

                # Check if Top N distinct-domain hubs are now full
                cur_ready = [s for s in self.store.list_sources() if s["enabled"] and s["status"] in ok_statuses]
                seen_roots = {extract_root_domain(s.get("api_url", "")) or s["key"] for s in cur_ready if s["key"] in tested_keys}
                if len(seen_roots) >= top_n or refill_round >= 2:
                    break

                # Bench ran dry and still < top_n -> auto crawl more sources!
                self.discover_message = f"候补名单已耗尽（当前达标 {len(verified_active)}/{top_n}），正在自动新一轮抓取补源..."
                self.store.add_log("league", "自动补抓", "info", self.discover_message)
                added = self.fill_pool_to_100(target_pool=100)
                if added == 0:
                    break

            final_ready = self.store.count_ready_1080p()
            bench_left = max(0, final_ready - top_n)
            self.discover_message = f"主力复测与递补完成：主力 Top {min(final_ready, top_n)}/{top_n} 全部达标，剩余候补 {bench_left} 个"
            self.store.add_log("league", "主力复测", "ready_1080p" if final_ready >= top_n else "low_res", self.discover_message)
            return self.store.list_sources()
        finally:
            self._scanning = False
            self._scan_lock.release()

    # ---------------- Background Screening ----------------

    def probe_single_source(self, source: Dict[str, Any], allow_auto_delete: bool = True, eliminate_slow: bool = False) -> Dict[str, Any]:
        settings = self.store.get_settings()
        timeout = float(settings.get("probe_timeout_sec", 3.5))
        strict_1080p = bool(settings.get("strict_1080p", True))
        auto_delete_failed = bool(settings.get("auto_delete_failed", True)) and allow_auto_delete
        enable_ad = bool(settings.get("enable_ad_filter", True))
        min_dur = int(settings.get("min_vod_duration_sec", 90))
        min_speed_kbps = float(settings.get("min_speed_kbps", 0) or 0)
        max_seek_ms = int(settings.get("max_seek_ms", 0) or 0)

        block_adult = bool(settings.get("block_adult", True))
        if block_adult and is_adult_content(source.get("name", ""), "", source.get("api_url", "")):
            self.store.record_probe_result(
                source["key"],
                ok=False,
                latency_ms=0,
                error="命中成人源关键词已拦截",
                strict_1080p=strict_1080p,
                force_delete=True,
            )
            return {"key": source["key"], "deleted": True}

        if is_junk_non_vod_site(source.get("name", ""), source.get("api_url", "")):
            self.store.record_probe_result(
                source["key"],
                ok=False,
                latency_ms=0,
                error="非影视纯MV杂站已自动剔除",
                strict_1080p=strict_1080p,
                force_delete=True,
            )
            return {"key": source["key"], "deleted": True}

        t0 = time.time()
        data = self._cms_request_with_mirrors(source, {"ac": "detail", "pg": 1}, timeout=max(timeout, 4.5))
        if not data or not isinstance(data.get("list"), list) or not data["list"]:
            self.store.record_probe_result(
                source["key"],
                ok=False,
                latency_ms=int((time.time() - t0) * 1000),
                error="CMS API 无响应或列表为空",
                strict_1080p=strict_1080p,
                auto_delete_failed=auto_delete_failed,
            )
            return self.store.get_source(source["key"]) or {"key": source["key"], "deleted": True}

        # Auto-detect adult/NSFW sites by inspecting sample catalog content (>=30% adult items -> force delete!)
        if block_adult:
            sample_items = data["list"][:12]
            adult_hits = sum(
                1 for it in sample_items if is_adult_content(it.get("vod_name", ""), it.get("type_name", ""))
            )
            if len(sample_items) >= 3 and (adult_hits / len(sample_items)) >= 0.30:
                self.store.record_probe_result(
                    source["key"],
                    ok=False,
                    latency_ms=int((time.time() - t0) * 1000),
                    error=f"抽样检测到成人站({adult_hits}/{len(sample_items)})已自动删除",
                    strict_1080p=strict_1080p,
                    force_delete=True,
                )
                return {"key": source["key"], "deleted": True}

        # Dispersed sampling (indices 0, 5, 10, 15, 1, 6, ...) avoids newly uploaded transcoding 404s at top of page 1!
        raw_items = data["list"][:20]
        ordered_indices: List[int] = []
        for step_start in (0, 5, 10, 15, 2, 7, 12, 17, 1, 3, 4, 6, 8, 9, 11, 13, 14, 16, 18, 19):
            if step_start < len(raw_items) and step_start not in ordered_indices:
                ordered_indices.append(step_start)

        best_probe: Optional[ProbeResult] = None
        best_title = ""
        last_err = "未找到可直连测速的 m3u8/mp4 线路"
        probed_count = 0

        for idx_it in ordered_indices:
            if probed_count >= 5:
                break
            item = raw_items[idx_it]
            if block_adult and is_adult_content(item.get("vod_name", ""), item.get("type_name", "")):
                continue
            lines = parse_cms_play_lines(item.get("vod_play_from", ""), item.get("vod_play_url", ""))
            # Prefer m3u8 lines first if a site offers both web-player and m3u8 lines
            lines.sort(key=lambda pair: (0 if "m3u8" in (pair[0] or "").lower() else 1))
            for _flag, eps in lines:
                first_url = eps[0][1]
                if not is_direct_stream_url(first_url):
                    continue
                probed_count += 1
                res = probe_url(
                    first_url,
                    source_key=source["key"],
                    headers=source.get("headers"),
                    mode="benchmark",
                    enable_ad_filter=enable_ad,
                    min_vod_duration_sec=min_dur,
                    timeout=timeout,
                )
                if res.playable:
                    if min_speed_kbps > 0 and res.speed_kbps > 0 and res.speed_kbps < min_speed_kbps:
                        last_err = f"带宽不足易卡顿 ({int(res.speed_kbps)}KB/s < {int(min_speed_kbps)}KB/s)"
                        break
                    if max_seek_ms > 0 and res.seek_latency_ms > max_seek_ms:
                        last_err = f"拖条延迟过高 ({res.seek_latency_ms}ms > {max_seek_ms}ms)"
                        break
                    if best_probe is None or res.quality.tier_rank > best_probe.quality.tier_rank or (
                        res.quality.tier_rank == best_probe.quality.tier_rank and res.speed_kbps > best_probe.speed_kbps
                    ):
                        best_probe = res
                        best_title = item.get("vod_name", "")
                    if _quality_passes(res.quality.tier, strict_1080p):
                        break
                else:
                    last_err = res.reason
                break
            if best_probe and _quality_passes(best_probe.quality.tier, strict_1080p):
                break

        if best_probe and best_probe.playable:
            self.store.record_probe_result(
                source["key"],
                ok=True,
                latency_ms=best_probe.latency_ms,
                tier=best_probe.quality.tier,
                resolution=best_probe.quality.label(),
                sample_title=best_title,
                ads_removed=best_probe.ads_removed,
                strict_1080p=strict_1080p,
                speed_kbps=best_probe.speed_kbps,
                seek_latency_ms=best_probe.seek_latency_ms,
                avg_seg_sec=best_probe.avg_seg_sec,
                is_peak_hour=_is_evening_peak_now(),
            )
        else:
            is_threshold_only = ("带宽不足" in last_err) or ("拖条延迟过高" in last_err)
            should_del = auto_delete_failed and (eliminate_slow or not is_threshold_only)
            self.store.record_probe_result(
                source["key"],
                ok=False,
                latency_ms=int((time.time() - t0) * 1000),
                error=last_err,
                strict_1080p=strict_1080p,
                auto_delete_failed=should_del,
            )
        return self.store.get_source(source["key"]) or {"key": source["key"], "deleted": True}

    def discover_and_screen(self, mode: str = "all") -> Dict[str, Any]:
        """Crawl zoo.ink and/or GitHub recent 6-month VOD sources (max 100), probe & stop at 30 1080P."""
        if not self._discover_lock.acquire(blocking=False):
            return {"ok": False, "message": "抓取任务正在进行中"}
        self._discovering = True
        found: List[Dict[str, Any]] = []
        summary_parts: List[str] = []
        try:
            settings = self.store.get_settings()
            gh_max = int(settings.get("github_max_sources", 100) or 100)
            target_1080p = int(settings.get("target_1080p_count", 30) or 30)

            if self.store.count_ready_1080p() >= target_1080p:
                msg = f"当前已有 {self.store.count_ready_1080p()} 个真 1080P 极速源（已达上限 {target_1080p}），停止继续抓取测速"
                self.discover_message = msg
                self.store.add_log("discover", "一键抓取", "info", msg)
                return {"ok": True, "discovered": 0, "message": msg}

            if mode in ("zoo", "all"):
                self.discover_message = "正在抓取 zoo.ink/tvbox.html 订阅列表..."
                self.store.add_log("discover", "zoo.ink", "info", self.discover_message)
                zres = discover_from_zoo()
                if zres.get("ok"):
                    found.extend(zres.get("sources", []))
                    summary_parts.append(f"zoo.ink 发现 {len(zres.get('sources', []))} 个源")
                else:
                    summary_parts.append(f"zoo.ink 抓取失败: {zres.get('error', '')}")

            if mode in ("github", "all"):
                self.discover_message = f"正在搜索 GitHub 近半年活跃点播源（采集上限 {gh_max} 个）..."
                self.store.add_log("discover", "GitHub", "info", self.discover_message)
                gres = discover_from_github_recent(days=180, max_sources=gh_max)
                if gres.get("ok"):
                    found.extend(gres.get("sources", []))
                    cap_txt = "（已达100源上限停止）" if gres.get("capped") else ""
                    summary_parts.append(f"GitHub 近半年采集 {len(gres.get('sources', []))} 个源{cap_txt}")

            dedup: Dict[str, Dict[str, Any]] = {}
            for s in found:
                if is_adult_content(s.get("name", ""), "", s.get("api_url", "")):
                    continue
                dedup.setdefault(s["api_url"].lower(), s)

            added_keys: List[str] = []
            for s in dedup.values():
                self.store.upsert_source(s["key"], s["name"], s["api_url"], s.get("headers") or {})
                added_keys.append(s["key"])

            if added_keys:
                self.discover_message = f"已采集 {len(added_keys)} 个候选源，并发筛选中（满 {target_1080p} 个真1080P即停，失效自动删除）..."
                self.store.add_log("discover", "并发筛选", "info", self.discover_message)
                to_probe = [s for s in self.store.list_sources() if s["key"] in set(added_keys)]
                batch_size = 5
                stopped_early = False
                for i in range(0, len(to_probe), batch_size):
                    if self.store.count_ready_1080p() >= target_1080p:
                        stopped_early = True
                        break
                    batch = to_probe[i : i + batch_size]
                    with ThreadPoolExecutor(max_workers=batch_size, thread_name_prefix="disc-probe") as pool:
                        futs = [pool.submit(self.probe_single_source, s) for s in batch]
                        for f in as_completed(futs):
                            try:
                                f.result()
                            except Exception:
                                pass
                if stopped_early:
                    summary_parts.append(f"真1080P已满 {target_1080p} 个提前停止测速")

            ready_cnt = self.store.count_ready_1080p()
            remaining = len(self.store.list_sources())
            self.discover_message = f"完成：{'，'.join(summary_parts)}；当前真1080P达标 {ready_cnt} 个 / 共 {remaining} 个源"
            self.store.add_log("discover", "一键抓取", "info", self.discover_message)
            # If still below top_fast_limit (default 8), auto-replenish across remaining channels until >= 8!
            min_required = max(1, int(settings.get("top_fast_limit", 8) or 8))
            if ready_cnt < min_required:
                self._replenish_until_enough(min_required, skip_modes={mode} if mode in ("zoo",) else set())
            return {"ok": True, "discovered": len(added_keys), "message": self.discover_message}
        finally:
            self._discovering = False
            self._discover_lock.release()

    def _probe_candidate_list(self, candidates: List[Dict[str, Any]], stop_at: int) -> int:
        """Upsert deduplicated candidates and probe in batches until count_ready_1080p() >= stop_at."""
        existing_urls = {s["api_url"].lower() for s in self.store.list_sources()}
        added_keys: List[str] = []
        for s in candidates:
            if is_adult_content(s.get("name", ""), "", s.get("api_url", "")):
                continue
            u_low = s["api_url"].lower()
            if u_low in existing_urls:
                continue
            existing_urls.add(u_low)
            saved = self.store.upsert_source(s["key"], s["name"], s["api_url"], s.get("headers") or {})
            added_keys.append(saved["key"])

        if not added_keys:
            return 0
        to_probe = [s for s in self.store.list_sources() if s["key"] in set(added_keys)]
        batch_size = 5
        for i in range(0, len(to_probe), batch_size):
            if self.store.count_ready_1080p() >= stop_at:
                break
            batch = to_probe[i : i + batch_size]
            with ThreadPoolExecutor(max_workers=batch_size, thread_name_prefix="replenish-probe") as pool:
                futs = [pool.submit(self.probe_single_source, s) for s in batch]
                for f in as_completed(futs):
                    try:
                        f.result()
                    except Exception:
                        pass
        return len(added_keys)

    def _replenish_until_enough(self, min_required: int = 8, skip_modes: Optional[set] = None) -> None:
        """Auto-replenish loop: Presets (31) -> zoo.ink -> GitHub page 1..3 until ready_1080p >= min_required."""
        skip = skip_modes or set()
        settings = self.store.get_settings()
        gh_max = int(settings.get("github_max_sources", 100) or 100)

        # Stage 1: Ensure all 31 curated presets have been tried
        if self.store.count_ready_1080p() < min_required and "presets" not in skip:
            self.discover_message = f"真1080P不足 {min_required} 个（当前 {self.store.count_ready_1080p()}），自动补导 31 个精选内置源并测速..."
            self.store.add_log("replenish", "自动补源", "info", self.discover_message)
            self._probe_candidate_list(list(PRESET_SOURCES), stop_at=min_required)

        # Stage 2: Crawl zoo.ink if still < min_required
        if self.store.count_ready_1080p() < min_required and "zoo" not in skip:
            self.discover_message = f"真1080P仍不足 {min_required} 个（当前 {self.store.count_ready_1080p()}），自动抓取 zoo.ink 补源..."
            self.store.add_log("replenish", "自动补源", "info", self.discover_message)
            zres = discover_from_zoo()
            if zres.get("ok"):
                self._probe_candidate_list(zres.get("sources", []), stop_at=min_required)

        # Stage 3: Paginated GitHub recent 6-month crawl (pages 1..3) until ready_1080p >= min_required
        for page in (1, 2, 3):
            if self.store.count_ready_1080p() >= min_required:
                break
            self.discover_message = f"真1080P不足 {min_required} 个（当前 {self.store.count_ready_1080p()}），自动循环抓取 GitHub 第 {page} 页..."
            self.store.add_log("replenish", "自动补源", "info", self.discover_message)
            gres = discover_from_github_recent(days=180, max_sources=gh_max, page=page)
            if not gres.get("ok") or not gres.get("sources"):
                break
            added = self._probe_candidate_list(gres.get("sources", []), stop_at=min_required)
            if added == 0:
                continue

        final_cnt = self.store.count_ready_1080p()
        self.discover_message = f"保底补源结束：当前真 1080P 达标源 {final_cnt} 个（目标 ≥ {min_required} 个）"
        self.store.add_log("replenish", "自动补源", "ready_1080p" if final_cnt >= min_required else "low_res", self.discover_message)

    def scan_all_sources(self, force_full: bool = False) -> List[Dict[str, Any]]:
        if not self._scan_lock.acquire(blocking=False):
            return self.store.list_sources()
        self._scanning = True
        try:
            settings = self.store.get_settings()
            target_1080p = int(settings.get("target_1080p_count", 15) or 15)
            min_required = max(1, int(settings.get("top_fast_limit", 8) or 8))
            sources = [s for s in self.store.list_sources() if s["enabled"]]
            if not sources:
                self._replenish_until_enough(min_required)
                return self.store.list_sources()

            if not force_full:
                if self.store.count_ready_1080p() >= target_1080p:
                    msg = f"达标真 1080P 极速源已满 {target_1080p} 个，停止继续测速"
                    self.discover_message = msg
                    self.store.add_log("scanner", "全量筛选", "info", msg)
                    return self.store.list_sources()
                sources.sort(key=lambda s: (0 if s["status"] == "pending" else 1, -s["score"]))

            batch_size = 4
            for i in range(0, len(sources), batch_size):
                if not force_full and self.store.count_ready_1080p() >= target_1080p:
                    msg = f"达标真 1080P 极速源已达到 {target_1080p} 个，自动停止后续测速"
                    self.discover_message = msg
                    self.store.add_log("scanner", "全量筛选", "info", msg)
                    break
                batch = sources[i : i + batch_size]
                with ThreadPoolExecutor(max_workers=batch_size, thread_name_prefix="cms-scan") as pool:
                    futs = [pool.submit(self.probe_single_source, s) for s in batch]
                    for f in as_completed(futs):
                        try:
                            f.result()
                        except Exception:
                            pass

            cur_ready = self.store.count_ready_1080p()
            self.store.add_log("scanner", "全量筛选", "info", f"测速完成：当前真 1080P 达标源 {cur_ready} 个")
            # Auto-replenish if ready_1080p dropped below top_fast_limit (default 8)!
            if cur_ready < min_required:
                self._replenish_until_enough(min_required)
            return self.store.list_sources()
        finally:
            self._scanning = False
            self._scan_lock.release()

    # ---------------- TVBox Config Generator ----------------

    def build_tvbox_config(self, base_url: str) -> Dict[str, Any]:
        settings = self.store.get_settings()
        strict_1080p = bool(settings.get("strict_1080p", True))
        top_limit = max(1, int(settings.get("top_fast_limit", 8) or 8))
        base = (settings.get("public_base_url") or base_url).rstrip("/")

        sites: List[Dict[str, Any]] = [
            {
                "key": "fnos_fast_agg",
                "name": f"⚡极速1080P聚合优选(Top{top_limit})",
                "type": 1,
                "api": f"{base}/api/cms",
                "searchable": 1,
                "quickSearch": 1,
                "filterable": 0,
            }
        ]

        added_single = 0
        seen_roots: Set[str] = set()
        for s in self.store.list_sources():
            if added_single >= top_limit:
                break
            if not s["enabled"] or s["is_circuit_open"]:
                continue
            if is_junk_non_vod_site(s.get("name", ""), s.get("api_url", "")):
                continue
            if strict_1080p and s["status"] not in ("ready_1080p",):
                continue
            if not strict_1080p and s["status"] not in ("ready_1080p", "ready_720p"):
                continue
            rd = extract_root_domain(s.get("api_url", "")) or s["key"]
            if rd in seen_roots:
                continue
            seen_roots.add(rd)
            tag = "1080P" if s["last_tier"] in ("1080P", "4K") else s["last_tier"]
            spd = float(s.get("avg_speed_kbps") or 0)
            spd_tag = f"{spd/1024:.1f}MB/s" if spd >= 1024 else (f"{int(spd)}KB/s" if spd > 0 else f"{int(s['avg_latency_ms'] or 0)}ms")
            sites.append(
                {
                    "key": s["key"],
                    "name": f"{s['name']} [{tag} {spd_tag}]",
                    "type": 1,
                    "api": f"{base}/api/cms/site/{s['key']}",
                    "searchable": 1,
                    "quickSearch": 1,
                    "filterable": 0,
                }
            )
            added_single += 1

        return {
            "sites": sites,
            "parses": [],
            "lives": [],
        }

    # ---------------- Live Super-CMS Gateway (/api/cms) ----------------

    def _encode_id(self, source_key: str, vod_id: str, title: str, cover: str = "") -> str:
        obj = {"s": source_key, "i": str(vod_id), "t": title}
        if cover:
            obj["p"] = cover
        payload = json.dumps(obj, ensure_ascii=False)
        return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")

    def _decode_id(self, encoded: str) -> Optional[Dict[str, str]]:
        try:
            pad = "=" * ((4 - len(encoded) % 4) % 4)
            raw = base64.urlsafe_b64decode((encoded + pad).encode("ascii"))
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return None

    def _cms_request_with_mirrors(self, source: Dict[str, Any], params: Dict[str, Any], timeout: float = 4.0) -> Optional[Dict[str, Any]]:
        """v2.4: Try primary source URL first; on failure automatically retry same-root-domain mirror URLs in DB."""
        data = _cms_request(source["api_url"], params, headers=source.get("headers"), timeout=timeout)
        if data and isinstance(data.get("list"), list):
            return data
        rd = extract_root_domain(source.get("api_url", ""))
        if not rd:
            return data
        primary_norm = (source.get("api_url") or "").strip().rstrip("/").lower()
        tried = {primary_norm}
        for other in self.store.list_sources():
            if not other["enabled"]:
                continue
            if extract_root_domain(other.get("api_url", "")) != rd:
                continue
            alt_norm = (other.get("api_url") or "").strip().rstrip("/").lower()
            if alt_norm in tried:
                continue
            tried.add(alt_norm)
            alt_data = _cms_request(other["api_url"], params, headers=other.get("headers"), timeout=min(timeout, 3.0))
            if alt_data and isinstance(alt_data.get("list"), list) and alt_data["list"]:
                return alt_data
            if len(tried) >= 3:
                break
        return data

    def _healthy_sources(self, only_site: str = "") -> List[Dict[str, Any]]:
        sources = self.store.list_sources()
        if only_site:
            matched = [s for s in sources if s["key"] == only_site and s["enabled"]]
            if matched:
                return matched
            # v2.2.4: If the requested single-site was eliminated/deleted, fall back to healthy pool instead of blank page!
        settings = self.store.get_settings()
        strict_1080p = bool(settings.get("strict_1080p", False))
        block_adult = bool(settings.get("block_adult", True))

        # v2.4: Deduplicate by root domain (eTLD+1) so Top-N are N distinct hubs; block adult & pure MV junk sites
        seen_roots = set()
        clean: List[Dict[str, Any]] = []
        for s in sources:
            if not s["enabled"] or s["is_circuit_open"]:
                continue
            if block_adult and is_adult_content(s.get("name", ""), "", s.get("api_url", "")):
                continue
            if is_junk_non_vod_site(s.get("name", ""), s.get("api_url", "")):
                continue
            rd = extract_root_domain(s.get("api_url", "")) or (s.get("api_url") or "").strip().rstrip("/").lower()
            if rd in seen_roots:
                continue
            seen_roots.add(rd)
            clean.append(s)

        if strict_1080p:
            ready = [s for s in clean if s["status"] == "ready_1080p"]
        else:
            ready = [s for s in clean if s["status"] in ("ready_1080p", "ready_720p")]
        if ready:
            return ready
        if clean:
            return clean
        return [s for s in sources if s["enabled"]]

    def handle_cms(self, query: Dict[str, str], base_url: str) -> Dict[str, Any]:
        wd = (query.get("wd") or "").strip()
        ids = (query.get("ids") or "").strip()
        pg = int(query.get("pg") or "1")
        type_id = (query.get("t") or "").strip()
        only_site = (query.get("site") or "").strip()

        if ids:
            return self._cms_detail(ids, base_url, only_site)
        if wd:
            return self._cms_search(wd, only_site)
        return self._cms_list(pg, only_site, type_id)

    def _get_cached_classes(self, primary: Dict[str, Any], block_adult: bool) -> List[Dict[str, Any]]:
        now = time.time()
        cached = self._class_cache.get(primary["key"])
        if cached and cached[0] > now:
            raw_classes = cached[1]
        else:
            ldata = _cms_request(primary["api_url"], {"ac": "list", "pg": 1}, headers=primary.get("headers"), timeout=3.5)
            raw_classes = (ldata.get("class") if isinstance(ldata, dict) else None) or []
            if isinstance(raw_classes, list) and raw_classes:
                self._class_cache[primary["key"]] = (now + 1800.0, raw_classes)
        out = []
        for c in raw_classes:
            if isinstance(c, dict):
                if block_adult and is_adult_content("", str(c.get("type_name", ""))):
                    continue
                out.append(c)
        return out

    def _cms_list(self, pg: int, only_site: str, type_id: str = "") -> Dict[str, Any]:
        settings = self.store.get_settings()
        block_adult = bool(settings.get("block_adult", True))
        enable_douban = bool(settings.get("enable_douban_home", True))

        # Douban Hot Movie/TV Wall for aggregated home & Douban category tabs
        if not only_site and enable_douban and (not type_id or type_id.startswith("db_")):
            db_items = fetch_douban_page(type_id=type_id, pg=pg, page_size=20, timeout=4.5)
            if db_items:
                out_list = []
                for it in db_items:
                    if block_adult and is_adult_content(it["title"], it["type_name"]):
                        continue
                    out_list.append(
                        {
                            "vod_id": self._encode_id("douban", it["id"], it["title"], cover=it["cover"]),
                            "vod_name": it["title"],
                            "vod_pic": it["cover"],
                            "vod_remarks": it["rate"],
                            "type_name": it["type_name"],
                        }
                    )
                return {
                    "code": 1,
                    "msg": "ok",
                    "page": pg,
                    "pagecount": 20,
                    "limit": len(out_list),
                    "total": 400,
                    "list": out_list,
                    "class": douban_classes() if (pg == 1 and not type_id) else [],
                }

        sources = self._healthy_sources(only_site)
        if not sources:
            return {"code": 1, "msg": "no sources", "page": pg, "pagecount": 1, "limit": 20, "total": 0, "list": [], "class": []}
        primary = sources[0]
        params: Dict[str, Any] = {"ac": "detail", "pg": pg}
        if type_id:
            params["t"] = type_id
        data = _cms_request(primary["api_url"], params, headers=primary.get("headers"), timeout=4.5)
        if not data or not isinstance(data.get("list"), list):
            # Fallback to ac=list if upstream doesn't support ac=detail for listing
            params["ac"] = "list"
            data = _cms_request(primary["api_url"], params, headers=primary.get("headers"), timeout=4.5)
        if not data or not isinstance(data.get("list"), list):
            return {"code": 1, "msg": "upstream empty", "page": pg, "pagecount": 1, "limit": 20, "total": 0, "list": [], "class": []}
        out_list = []
        for item in data["list"]:
            title = item.get("vod_name", "")
            tname = item.get("type_name", "")
            if block_adult and is_adult_content(title, tname):
                continue
            out_list.append(
                {
                    "vod_id": self._encode_id(primary["key"], item.get("vod_id", ""), title),
                    "vod_name": title,
                    "vod_pic": fix_pic_url(item.get("vod_pic", ""), primary["api_url"]),
                    "vod_remarks": item.get("vod_remarks", ""),
                    "type_name": tname,
                }
            )
        classes: List[Dict[str, Any]] = []
        if data.get("class"):
            for c in data.get("class", []) or []:
                if isinstance(c, dict) and not (block_adult and is_adult_content("", str(c.get("type_name", "")))):
                    classes.append(c)
        elif pg == 1 and not type_id:
            classes = self._get_cached_classes(primary, block_adult)
        return {
            "code": 1,
            "msg": "ok",
            "page": pg,
            "pagecount": data.get("pagecount", 10),
            "limit": len(out_list),
            "total": data.get("total", len(out_list)),
            "list": out_list,
            "class": classes,
        }

    def _cms_search(self, wd: str, only_site: str) -> Dict[str, Any]:
        block_adult = bool(self.store.get_settings().get("block_adult", True))
        if block_adult and is_adult_content(wd):
            return {"code": 1, "msg": "blocked", "page": 1, "pagecount": 1, "limit": 0, "total": 0, "list": []}

        cache_key = f"{only_site}|{wd.lower()}"
        now_ts = time.time()
        cached = self._search_cache.get(cache_key)
        if cached and cached[0] > now_ts:
            return cached[1]

        top_limit = max(1, int(self.store.get_settings().get("top_fast_limit", 8) or 8))
        all_healthy = self._healthy_sources(only_site)
        sources = all_healthy[:top_limit]
        if not sources:
            return {"code": 1, "msg": "no sources", "page": 1, "pagecount": 1, "limit": 0, "total": 0, "list": []}

        results: List[Dict[str, Any]] = []
        by_norm: Dict[str, Dict[str, Any]] = {}

        wd_norm = re.sub(r"\W+", "", wd.lower())

        def _search_one(src: Dict[str, Any]) -> List[Dict[str, Any]]:
            data = _cms_request(src["api_url"], {"ac": "detail", "wd": wd}, headers=src.get("headers"), timeout=4.5)
            if not data or not isinstance(data.get("list"), list) or not data["list"]:
                data = _cms_request(src["api_url"], {"ac": "list", "wd": wd}, headers=src.get("headers"), timeout=3.0)
            if not data or not isinstance(data.get("list"), list):
                return []
            items = []
            for it in data["list"][:10]:
                title = (it.get("vod_name") or "").strip()
                tname = (it.get("type_name") or "").strip()
                if not title:
                    continue
                if block_adult and is_adult_content(title, tname):
                    continue
                # Filter out CMS sites that ignore `wd` and dump unrelated latest videos
                if len(wd_norm) >= 2:
                    t_norm = re.sub(r"\W+", "", title.lower())
                    if wd_norm not in t_norm:
                        overlap = sum(1 for ch in set(wd_norm) if ch in t_norm)
                        if overlap < max(2, int(len(set(wd_norm)) * 0.6)):
                            continue
                items.append(
                    {
                        "vod_id": self._encode_id(src["key"], it.get("vod_id", ""), title),
                        "vod_name": title,
                        "vod_pic": fix_pic_url(it.get("vod_pic", ""), src["api_url"]),
                        "vod_remarks": f"{it.get('vod_remarks', '')} · {src['name']}".strip(" ·"),
                        "type_name": tname,
                        "_score": src["score"],
                        "_exact": 1 if title.lower() == wd.lower() else 0,
                        "_mem": (
                            re.sub(r"\W+", "", title.lower()),
                            src["key"],
                            title,
                            src.get("name", src["key"]),
                            src["api_url"],
                            str(it.get("vod_id", "")),
                        ),
                    }
                )
            return items

        t_start = time.time()
        all_hits: List[Dict[str, Any]] = []
        responded = 0
        pool = ThreadPoolExecutor(max_workers=min(10, max(1, len(sources))))
        try:
            futs = [pool.submit(_search_one, s) for s in sources]
            try:
                # Evening-peak safe timeout (4.2s) with fast early-return when >=3 sources returned >=5 hits!
                for f in as_completed(futs, timeout=4.2):
                    responded += 1
                    try:
                        all_hits.extend(f.result())
                    except Exception:
                        pass
                    if responded >= 3 and len(all_hits) >= 5 and (time.time() - t_start) >= 1.2:
                        break
            except Exception:
                pass
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

        # Fallback wave: if Top-N returned <3 hits, expand to remembered original sources + bench sources!
        if not only_site and len(all_hits) < 3:
            used_keys = {s["key"] for s in sources}
            used_urls = {(s.get("api_url") or "").strip().rstrip("/").lower() for s in sources}
            extra_pool: List[Dict[str, Any]] = []

            # Priority 1: Remembered original sources that previously matched this title (v2.4.1)!
            mem_rows = self.store.find_title_sources(wd_norm, limit=6)
            mem_keys: Set[str] = set()
            for mr in mem_rows:
                m_url = (mr.get("api_url") or "").strip()
                m_norm = m_url.rstrip("/").lower()
                if not m_url or m_norm in used_urls or mr["source_key"] in used_keys:
                    continue
                if block_adult and is_adult_content(mr.get("source_name", ""), "", m_url):
                    continue
                extra_pool.append(
                    {
                        "key": mr["source_key"],
                        "name": mr.get("source_name") or mr["source_key"],
                        "api_url": m_url,
                        "headers": {},
                        "score": 0.65,
                    }
                )
                used_keys.add(mr["source_key"])
                used_urls.add(m_norm)
                mem_keys.add(mr["source_key"])

            # Priority 2: Healthy bench & remaining sources
            for s in all_healthy[top_limit:]:
                if len(extra_pool) >= 8:
                    break
                if s["key"] not in used_keys:
                    extra_pool.append(s)
                    used_keys.add(s["key"])
            if len(extra_pool) < 6:
                for s in self.store.list_sources():
                    if len(extra_pool) >= 8:
                        break
                    if (
                        s["enabled"]
                        and not s["is_circuit_open"]
                        and s["key"] not in used_keys
                        and s["status"] in ("ready_1080p", "ready_720p", "low_res")
                        and not (block_adult and is_adult_content(s.get("name", ""), "", s.get("api_url", "")))
                    ):
                        extra_pool.append(s)
                        used_keys.add(s["key"])
            if extra_pool:
                before_extra = len(all_hits)
                epool = ThreadPoolExecutor(max_workers=min(8, len(extra_pool)))
                try:
                    efuts = [epool.submit(_search_one, s) for s in extra_pool[:8]]
                    try:
                        for f in as_completed(efuts, timeout=3.5):
                            try:
                                all_hits.extend(f.result())
                            except Exception:
                                pass
                    except Exception:
                        pass
                finally:
                    epool.shutdown(wait=False, cancel_futures=True)
                if mem_keys and len(all_hits) > before_extra:
                    self.store.add_log("cms", "片名记忆复活", "ready_1080p", f"当前主力未搜全，已从历史记忆原源复活搜出「{wd}」")

        all_hits.sort(key=lambda x: (-x["_exact"], -x["_score"]))
        mem_to_save: List[Any] = []
        for h in all_hits:
            mem_item = h.pop("_mem", None)
            if mem_item and len(mem_to_save) < 12:
                mem_to_save.append(mem_item)
            norm = re.sub(r"\W+", "", h["vod_name"].lower())
            if not only_site and norm in by_norm:
                if not by_norm[norm]["vod_pic"] and h["vod_pic"]:
                    by_norm[norm]["vod_pic"] = h["vod_pic"]
                continue
            h.pop("_score", None)
            h.pop("_exact", None)
            if not only_site:
                by_norm[norm] = h
            results.append(h)

        if mem_to_save:
            threading.Thread(target=self.store.record_title_sources_batch, args=(mem_to_save,), daemon=True).start()

        elapsed_ms = int((time.time() - t_start) * 1000)
        self.store.add_log("cms", "极速搜索", "info", f"搜索「{wd}」耗时 {elapsed_ms}ms，命中 {len(results)} 条结果", latency_ms=elapsed_ms)
        resp_obj = {"code": 1, "msg": "ok", "page": 1, "pagecount": 1, "limit": len(results), "total": len(results), "list": results}
        if results:
            if len(self._search_cache) > 128:
                self._search_cache.clear()
            self._search_cache[cache_key] = (time.time() + 120.0, resp_obj)
        return resp_obj

    def _rewrite_play_url(self, raw_url: str, source_key: str, base_url: str, enable_proxy: bool) -> str:
        if not enable_proxy or not is_hls_url(raw_url):
            return raw_url
        token = WARM_CACHE.register_token(raw_url, source_key=source_key)
        # MUST end with .m3u8 so TVBox / ExoPlayer recognizes it as a direct HLS stream without sniffing!
        return f"{base_url}/proxy/m3u8/{token}/index.m3u8"

    def _cms_detail(self, ids: str, base_url: str, only_site: str) -> Dict[str, Any]:
        settings = self.store.get_settings()
        base = (settings.get("public_base_url") or base_url).rstrip("/")
        strict_1080p = bool(settings.get("strict_1080p", True))
        block_adult = bool(settings.get("block_adult", True))
        enable_ad = bool(settings.get("enable_ad_filter", True))
        enable_proxy = bool(settings.get("enable_m3u8_proxy", True))
        warm_seg = bool(settings.get("enable_warm_first_seg", True))
        min_dur = int(settings.get("min_vod_duration_sec", 90))
        timeout = min(float(settings.get("probe_timeout_sec", 3.5)), 2.8)

        req_id = ids.split(",")[0]
        cache_key = f"{req_id}|{only_site}|{base}|{int(strict_1080p)}|{int(enable_proxy)}"
        now_ts = time.time()
        cached_detail = self._detail_cache.get(cache_key)
        if cached_detail and cached_detail[0] > now_ts:
            return cached_detail[1]

        decoded = self._decode_id(req_id)
        if not decoded:
            self.store.add_log("cms", "详情解析", "failed", f"无法解码 vod_id: {req_id[:40]}")
            return {"code": 1, "msg": "invalid id", "list": []}

        src_key = decoded["s"]
        vod_id = decoded["i"]
        title = decoded.get("t", "")
        douban_cover = decoded.get("p", "")

        top_limit = max(1, int(settings.get("top_fast_limit", 10) or 10))
        sources = self._healthy_sources(only_site)[:top_limit]
        src_map = {s["key"]: s for s in sources}
        if src_key != "douban" and src_key not in src_map:
            s_direct = self.store.get_source(src_key)
            if s_direct:
                src_map[src_key] = s_direct

        # v2.2.3: Detect if the original source in watch history was eliminated/deleted!
        src_eliminated = src_key != "douban" and src_key not in src_map
        revive_sources = self._healthy_sources("")[:top_limit] if (src_eliminated and only_site) else sources

        # Fast-path: Douban home items already pre-resolved in NAS RAM -> 0ms candidate lookup!
        candidates: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        norm_title = re.sub(r"\W+", "", title.lower())
        if src_key == "douban" and norm_title:
            pre = self._douban_candidates_cache.get(norm_title)
            if pre and pre[0] > time.time():
                candidates = list(pre[1])

        if not candidates:
            fetch_futs = []
            pool = ThreadPoolExecutor(max_workers=8)
            try:
                if src_key != "douban" and src_key in src_map:
                    s0 = src_map[src_key]
                    fetch_futs.append(
                        pool.submit(
                            lambda: (s0, (_cms_request(s0["api_url"], {"ac": "detail", "ids": vod_id}, headers=s0.get("headers"), timeout=4.0) or {}).get("list"))
                        )
                    )
                if (not only_site or src_eliminated) and title:
                    max_cross = 8 if (src_key == "douban" or src_eliminated) else 4
                    other_srcs = [s for s in revive_sources if s["key"] != src_key][:max_cross]
                    for os_src in other_srcs:
                        def _fetch_same(s=os_src):
                            sd = _cms_request(s["api_url"], {"ac": "detail", "wd": title}, headers=s.get("headers"), timeout=4.0)
                            if not sd or not isinstance(sd.get("list"), list):
                                return s, None
                            best = None
                            for it in sd["list"][:6]:
                                cand_t = (it.get("vod_name") or "").strip()
                                if cand_t.lower() == title.strip().lower() or re.sub(r"\W+", "", cand_t.lower()) == norm_title:
                                    return s, [it]
                                if best is None and norm_title and norm_title in re.sub(r"\W+", "", cand_t.lower()):
                                    best = it
                            return s, ([best] if best else None)
                        fetch_futs.append(pool.submit(_fetch_same))

                try:
                    for f in as_completed(fetch_futs, timeout=4.5):
                        try:
                            s_obj, lst = f.result()
                            if isinstance(lst, list) and lst:
                                candidates.append((s_obj, lst[0]))
                        except Exception:
                            pass
                except Exception:
                    pass
            finally:
                pool.shutdown(wait=False, cancel_futures=True)

            # Second-wave revival: check remembered original sources FIRST, then all healthy + bench!
            if not candidates and title:
                mem_rows = self.store.find_title_sources(norm_title, limit=6)
                for mr in mem_rows:
                    m_url = (mr.get("api_url") or "").strip()
                    if not m_url or (block_adult and is_adult_content(mr.get("source_name", ""), "", m_url)):
                        continue
                    fake_src = {
                        "key": mr["source_key"],
                        "name": mr.get("source_name") or mr["source_key"],
                        "api_url": m_url,
                        "headers": {},
                        "score": 0.65,
                        "avg_speed_kbps": 0.0,
                        "last_tier": "高清",
                    }
                    got_lst = None
                    if mr.get("raw_vod_id"):
                        d_id = _cms_request(m_url, {"ac": "detail", "ids": mr["raw_vod_id"]}, timeout=3.5)
                        if d_id and isinstance(d_id.get("list"), list) and d_id["list"]:
                            got_lst = d_id["list"]
                    if not got_lst:
                        d_wd = _cms_request(m_url, {"ac": "detail", "wd": title}, timeout=3.5)
                        if d_wd and isinstance(d_wd.get("list"), list) and d_wd["list"]:
                            for it_m in d_wd["list"][:6]:
                                if re.sub(r"\W+", "", (it_m.get("vod_name") or "").lower()) == norm_title:
                                    got_lst = [it_m]
                                    break
                            if not got_lst:
                                got_lst = [d_wd["list"][0]]
                    if got_lst:
                        candidates.append((fake_src, got_lst[0]))
                        self.store.add_log(
                            "cms",
                            "片名记忆复活",
                            "ready_1080p",
                            f"已从曾看过的原源({fake_src['name']})直接复活「{title}」播放线路",
                        )
                        break

            if not candidates and title:
                fallback_pool = self._healthy_sources("")[:top_limit]
                seen_k = {s["key"] for s in fallback_pool}
                for s in self.store.list_sources():
                    if len(fallback_pool) >= top_limit + 6:
                        break
                    if (
                        s["enabled"]
                        and not s["is_circuit_open"]
                        and s["key"] not in seen_k
                        and s["status"] in ("ready_1080p", "ready_720p", "low_res")
                        and not (block_adult and is_adult_content(s.get("name", ""), "", s.get("api_url", "")))
                    ):
                        fallback_pool.append(s)
                        seen_k.add(s["key"])
                if fallback_pool:
                    revived = self._search_candidates_by_title(title, norm_title, fallback_pool, timeout=4.0)
                    if revived:
                        candidates.extend(revived)

            if candidates and (src_eliminated or (only_site and all(c[0]["key"] != only_site for c in candidates))):
                self.store.add_log(
                    "cms",
                    "历史复活",
                    "ready_1080p",
                    f"原源({src_key})已淘汰或失效，已按片名「{title}」自动从当前极速源无缝复活 {len(candidates)} 条源",
                )
            if src_key == "douban" and candidates and norm_title:
                self._douban_candidates_cache[norm_title] = (time.time() + 3 * 3600.0, list(candidates))

        if not candidates:
            self.store.add_log("cms", "详情解析", "failed", f"「{title}」上游详情未返回数据 (src={src_key})")
            return {"code": 1, "msg": "detail not found", "list": []}

        if block_adult and is_adult_content(candidates[0][1].get("vod_name", ""), candidates[0][1].get("type_name", "")):
            return {"code": 1, "msg": "blocked adult", "list": []}

        # v2.4.1: Remember title -> original source(s) in SQLite for future search & playback revival!
        detail_mem_rows = []
        for s_m, it_m in candidates[:6]:
            t_m = (it_m.get("vod_name") or title or "").strip()
            nt_m = re.sub(r"\W+", "", t_m.lower())
            if nt_m and s_m.get("api_url"):
                detail_mem_rows.append((nt_m, s_m["key"], t_m, s_m.get("name", s_m["key"]), s_m["api_url"], str(it_m.get("vod_id", ""))))
        if detail_mem_rows:
            threading.Thread(target=self.store.record_title_sources_batch, args=(detail_mem_rows,), daemon=True).start()

        # Rank candidate lines immediately by pre-measured real bandwidth & quality score (NO blocking probe!)
        # and fire async background WARM pre-fetching of the #1 line's M3U8 + Seg0 + Seg1 into NAS RAM!
        ranked_lines: List[Tuple[float, float, str, str, Dict[str, Any], str, List[Tuple[str, str]], List[str], str]] = []
        seen_ep_urls = set()
        for s, item in candidates:
            lines = parse_cms_play_lines(item.get("vod_play_from", ""), item.get("vod_play_url", ""))
            src_spd = float(s.get("avg_speed_kbps") or 0)
            src_score = float(s.get("score") or 0)
            spd_txt = f" {src_spd/1024:.1f}M/s" if src_spd >= 1024 else (f" {int(src_spd)}K/s" if src_spd > 0 else "")
            tier_txt = s.get("last_tier") if s.get("last_tier") in ("4K", "1080P", "720P") else "高清"
            item_norm_title = re.sub(r"\W+", "", (item.get("vod_name") or "").lower())
            for flag, eps in lines[:2]:
                if not is_direct_stream_url(eps[0][1]):
                    continue
                if eps[0][1] in seen_ep_urls:
                    continue
                seen_ep_urls.add(eps[0][1])
                label = f"{s['name']}-{tier_txt}{spd_txt}"
                ep_parts = []
                rewritten_urls = [self._rewrite_play_url(eu, s["key"], base, enable_proxy) for _en, eu in eps]
                tok_list: List[str] = []
                for idx_ep, (en, eu) in enumerate(eps):
                    rw = rewritten_urls[idx_ep]
                    tok_ep = rw.split("/proxy/m3u8/", 1)[1].split("/", 1)[0] if "/proxy/m3u8/" in rw else ""
                    tok_list.append(tok_ep)
                    # Register next-episode pre-warm + full /vol2 disk cache link (episode N -> episode N+1)
                    if enable_proxy and tok_ep and idx_ep + 1 < len(eps) and is_hls_url(eps[idx_ep + 1][1]):
                        nxt_rw = rewritten_urls[idx_ep + 1]
                        tok_nxt = nxt_rw.split("/proxy/m3u8/", 1)[1].split("/", 1)[0] if "/proxy/m3u8/" in nxt_rw else ""
                        WARM_CACHE.set_next_episode(tok_ep, eps[idx_ep + 1][1], s["key"], next_token=tok_nxt)
                    ep_parts.append(f"{en}${rw}")
                rewritten = "#".join(ep_parts)
                ranked_lines.append((-src_spd, -src_score, label, rewritten, s, eps[0][1], eps, tok_list, item_norm_title))

        ranked_lines.sort(key=lambda x: (x[0], x[1]))

        # v2.2.1: Strict server-side failover binding (exact title + exact episode number; zero blind index fallback)
        if enable_proxy and len(ranked_lines) >= 2:
            register_strict_backups(ranked_lines)

        # v2.2.4: Persist proxy tokens + metadata to SQLite in background so NAS restart / next-day resume never hits 403!
        if enable_proxy and ranked_lines:
            persist_rows = []
            for rl in ranked_lines[:2]:
                s_o = rl[4]
                eps_l = rl[6]
                toks_l = rl[7]
                t_name = title or (candidates[0][1].get("vod_name") or "")
                n_l = len(eps_l)
                for idx_e, (en, eu) in enumerate(eps_l[:60]):
                    tk = toks_l[idx_e]
                    if tk:
                        persist_rows.append((tk, eu, s_o["key"], t_name, en, n_l, WARM_CACHE.get_backup_urls(tk)))
            if persist_rows:
                threading.Thread(target=self.store.save_proxy_tokens_batch, args=(persist_rows,), daemon=True).start()

        # Async pre-warm top 1-2 lines into NAS RAM so ExoPlayer hits 0ms RAM cache immediately!
        if enable_proxy and warm_seg and ranked_lines:
            for _, _, _, _, s_obj, first_ep_url, _, _, _ in ranked_lines[:2]:
                threading.Thread(
                    target=probe_url,
                    kwargs={
                        "url": first_ep_url,
                        "source_key": s_obj["key"],
                        "headers": s_obj.get("headers"),
                        "mode": "warm",
                        "enable_ad_filter": enable_ad,
                        "min_vod_duration_sec": min_dur,
                        "timeout": max(timeout, 4.0),
                    },
                    daemon=True,
                ).start()

        base_item = dict(candidates[0][1])
        base_item["vod_id"] = req_id
        cms_pic = fix_pic_url(base_item.get("vod_pic", ""), candidates[0][0]["api_url"])
        base_item["vod_pic"] = douban_cover or cms_pic

        if ranked_lines:
            base_item["vod_play_from"] = "$$$".join(x[2] for x in ranked_lines)
            base_item["vod_play_url"] = "$$$".join(x[3] for x in ranked_lines)
            base_item["vod_remarks"] = f"已优选 {len(ranked_lines)} 条极速线路"
            self.store.add_log("cms", "详情选源", "ready_1080p", f"「{title}」秒返 {len(ranked_lines)} 条线路并启动后台预热")

        resp_obj = {"code": 1, "msg": "ok", "list": [base_item]}
        if len(self._detail_cache) > 128:
            self._detail_cache.clear()
        self._detail_cache[cache_key] = (time.time() + 300.0, resp_obj)
        return resp_obj

    def revive_episode_url(
        self, title: str, ep_name: str, total_eps: int = 1, exclude_source: str = ""
    ) -> List[Tuple[str, str]]:
        """v2.2.4: Dynamically find strict-matched replacement HLS URLs for a dead/expired M3U8 token."""
        title = (title or "").strip()
        if not title:
            return []
        target_ek = _normalize_ep_key(ep_name, max(1, int(total_eps or 1)))
        if not target_ek:
            return []
        norm_t = re.sub(r"\W+", "", title.lower())
        settings = self.store.get_settings()
        top_limit = max(1, int(settings.get("top_fast_limit", 10) or 10))
        sources = [s for s in self._healthy_sources("")[:top_limit] if s["key"] != exclude_source]
        if not sources:
            return []
        cands = self._search_candidates_by_title(title, norm_t, sources, timeout=2.5)
        cands.sort(key=lambda x: (-float(x[0].get("avg_speed_kbps") or 0), -float(x[0].get("score") or 0)))
        out: List[Tuple[str, str]] = []
        seen = set()
        for s_obj, item in cands:
            item_norm = re.sub(r"\W+", "", (item.get("vod_name") or "").lower())
            if item_norm != norm_t:
                continue
            lines = parse_cms_play_lines(item.get("vod_play_from", ""), item.get("vod_play_url", ""))
            for _fl, eps in lines[:2]:
                if (total_eps == 1) != (len(eps) == 1):
                    continue
                for en, eu in eps:
                    if not is_hls_url(eu) or eu in seen:
                        continue
                    if _normalize_ep_key(en, len(eps)) == target_ek:
                        seen.add(eu)
                        out.append((eu, s_obj["key"]))
                        break
                if len(out) >= 3:
                    return out
        return out
