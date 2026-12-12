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
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode, urljoin, urlparse
from urllib.request import Request, urlopen

from db import Store
from discoverer import discover_from_github_recent, discover_from_zoo
from stream_probe import DEFAULT_UA, ProbeResult, is_direct_stream_url, is_hls_url, probe_url
from warm_cache import WARM_CACHE


_ADULT_CONTENT_KEYWORDS = (
    "伦理", "福利", "成人", "情色", "三级", "理论", "午夜", "色情", "18+", "里番", "无码", "有码",
    "麻豆", "偷拍", "自拍", "乱伦", "丝袜", "制服", "激情", "诱惑", "女优", "禁片", "写真",
    "街拍", "草榴", "香蕉", "黄瓜", "抖阴", "快猫", "杏吧", "番号", "肉番", "中文字幕av",
    "日本av", "国产av", "欧美av", "av解说", "porn", "hentai", "nsfw", "18x", "jav",
)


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
        self._stop_event = threading.Event()
        self._scheduler_thread: Optional[threading.Thread] = None

    @property
    def is_scanning(self) -> bool:
        return self._scanning or self._discovering

    def start_scheduler(self) -> None:
        if self._scheduler_thread and self._scheduler_thread.is_alive():
            return
        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True, name="vod-scanner")
        self._scheduler_thread.start()

    def stop_scheduler(self) -> None:
        self._stop_event.set()

    def _scheduler_loop(self) -> None:
        """Run a full scan every day at 02:00 AM local time."""
        while not self._stop_event.is_set():
            settings = self.store.get_settings()
            target_hour = int(settings.get("daily_scan_hour", 2) or 2) % 24
            now = datetime.now()
            next_run = now.replace(hour=target_hour, minute=0, second=0, microsecond=0)
            if next_run <= now:
                next_run += timedelta(days=1)
            wait_sec = max(10.0, (next_run - now).total_seconds())
            self.store.add_log(
                "scheduler",
                "定时巡检",
                "info",
                f"下次凌晨全量测速时间：{next_run.strftime('%Y-%m-%d %H:%M:%S')}",
            )
            if self._stop_event.wait(wait_sec):
                return
            try:
                self.store.add_log("scheduler", "定时巡检", "info", "开始执行每日凌晨 02:00 全量测速")
                self.scan_all_sources(force_full=True)
            except Exception as exc:
                self.store.add_log("scheduler", "定时巡检", "failed", f"定时巡检异常: {exc}")

    # ---------------- Background Screening ----------------

    def probe_single_source(self, source: Dict[str, Any]) -> Dict[str, Any]:
        settings = self.store.get_settings()
        timeout = float(settings.get("probe_timeout_sec", 3.5))
        strict_1080p = bool(settings.get("strict_1080p", True))
        auto_delete_failed = bool(settings.get("auto_delete_failed", True))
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
                auto_delete_failed=True,
            )
            return {"key": source["key"], "deleted": True}

        t0 = time.time()
        data = _cms_request(
            source["api_url"],
            {"ac": "detail", "pg": 1},
            headers=source.get("headers"),
            timeout=max(timeout, 4.5),
        )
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

        # Sample up to 3 items that have direct stream URLs
        best_probe: Optional[ProbeResult] = None
        best_title = ""
        last_err = "未找到可直连测速的 m3u8/mp4 线路"
        probed_count = 0

        for item in data["list"][:12]:
            if probed_count >= 3:
                break
            if block_adult and is_adult_content(item.get("vod_name", ""), item.get("type_name", "")):
                continue
            lines = parse_cms_play_lines(item.get("vod_play_from", ""), item.get("vod_play_url", ""))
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
            )
        else:
            # Never auto-delete a source that failed only because of optional speed/seek threshold
            is_threshold_only = ("带宽不足" in last_err) or ("拖条延迟过高" in last_err)
            self.store.record_probe_result(
                source["key"],
                ok=False,
                latency_ms=int((time.time() - t0) * 1000),
                error=last_err,
                strict_1080p=strict_1080p,
                auto_delete_failed=(auto_delete_failed and not is_threshold_only),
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
            return {"ok": True, "discovered": len(added_keys), "message": self.discover_message}
        finally:
            self._discovering = False
            self._discover_lock.release()

    def scan_all_sources(self, force_full: bool = False) -> List[Dict[str, Any]]:
        if not self._scan_lock.acquire(blocking=False):
            return self.store.list_sources()
        self._scanning = True
        try:
            settings = self.store.get_settings()
            target_1080p = int(settings.get("target_1080p_count", 30) or 30)
            sources = [s for s in self.store.list_sources() if s["enabled"]]
            if not sources:
                return []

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
            self.store.add_log(
                "scanner",
                "全量筛选",
                "info",
                f"测速完成：当前真 1080P 达标源 {self.store.count_ready_1080p()} 个",
            )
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
        for s in self.store.list_sources():
            if added_single >= top_limit:
                break
            if not s["enabled"] or s["is_circuit_open"]:
                continue
            if strict_1080p and s["status"] not in ("ready_1080p",):
                continue
            if not strict_1080p and s["status"] not in ("ready_1080p", "ready_720p"):
                continue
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

    def _encode_id(self, source_key: str, vod_id: str, title: str) -> str:
        payload = json.dumps({"s": source_key, "i": str(vod_id), "t": title}, ensure_ascii=False)
        return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")

    def _decode_id(self, encoded: str) -> Optional[Dict[str, str]]:
        try:
            pad = "=" * ((4 - len(encoded) % 4) % 4)
            raw = base64.urlsafe_b64decode((encoded + pad).encode("ascii"))
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return None

    def _healthy_sources(self, only_site: str = "") -> List[Dict[str, Any]]:
        sources = self.store.list_sources()
        if only_site:
            return [s for s in sources if s["key"] == only_site and s["enabled"]]
        healthy = [s for s in sources if s["enabled"] and not s["is_circuit_open"]]
        if not healthy:
            healthy = [s for s in sources if s["enabled"]]
        return healthy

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
        block_adult = bool(self.store.get_settings().get("block_adult", True))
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
        top_limit = max(1, int(self.store.get_settings().get("top_fast_limit", 8) or 8))
        sources = self._healthy_sources(only_site)[:top_limit]
        if not sources:
            return {"code": 1, "msg": "no sources", "page": 1, "pagecount": 1, "limit": 0, "total": 0, "list": []}

        results: List[Dict[str, Any]] = []
        by_norm: Dict[str, Dict[str, Any]] = {}

        def _search_one(src: Dict[str, Any]) -> List[Dict[str, Any]]:
            # Use ac=detail so MacCMS returns vod_pic posters!
            data = _cms_request(src["api_url"], {"ac": "detail", "wd": wd}, headers=src.get("headers"), timeout=3.8)
            if not data or not isinstance(data.get("list"), list) or not data["list"]:
                data = _cms_request(src["api_url"], {"ac": "list", "wd": wd}, headers=src.get("headers"), timeout=3.0)
            if not data or not isinstance(data.get("list"), list):
                return []
            items = []
            for it in data["list"][:8]:
                title = (it.get("vod_name") or "").strip()
                tname = (it.get("type_name") or "").strip()
                if not title:
                    continue
                if block_adult and is_adult_content(title, tname):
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
                    }
                )
            return items

        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(_search_one, s) for s in sources]
            all_hits: List[Dict[str, Any]] = []
            for f in as_completed(futs):
                try:
                    all_hits.extend(f.result())
                except Exception:
                    pass

        all_hits.sort(key=lambda x: (-x["_exact"], -x["_score"]))
        for h in all_hits:
            norm = re.sub(r"\W+", "", h["vod_name"].lower())
            if not only_site and norm in by_norm:
                # Backfill missing poster from another source with the same title
                if not by_norm[norm]["vod_pic"] and h["vod_pic"]:
                    by_norm[norm]["vod_pic"] = h["vod_pic"]
                continue
            h.pop("_score", None)
            h.pop("_exact", None)
            if not only_site:
                by_norm[norm] = h
            results.append(h)

        self.store.add_log("cms", "聚合搜索", "info", f"搜索「{wd}」命中 {len(results)} 条结果")
        return {"code": 1, "msg": "ok", "page": 1, "pagecount": 1, "limit": len(results), "total": len(results), "list": results}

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

        sources = self._healthy_sources(only_site)
        src_map = {s["key"]: s for s in sources}
        if src_key not in src_map:
            s_direct = self.store.get_source(src_key)
            if s_direct:
                src_map[src_key] = s_direct

        candidates: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        if src_key in src_map:
            d0 = _cms_request(src_map[src_key]["api_url"], {"ac": "detail", "ids": vod_id}, headers=src_map[src_key].get("headers"), timeout=3.0)
            if d0 and isinstance(d0.get("list"), list) and d0["list"]:
                candidates.append((src_map[src_key], d0["list"][0]))

        if not only_site and title:
            other_srcs = [s for s in sources if s["key"] != src_key][:4]

            def _fetch_same(s: Dict[str, Any]) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
                sd = _cms_request(s["api_url"], {"ac": "detail", "wd": title}, headers=s.get("headers"), timeout=2.5)
                if not sd or not isinstance(sd.get("list"), list):
                    return None
                for it in sd["list"][:5]:
                    if (it.get("vod_name") or "").strip().lower() == title.strip().lower():
                        return s, it
                return None

            with ThreadPoolExecutor(max_workers=4) as pool:
                for f in as_completed([pool.submit(_fetch_same, s) for s in other_srcs]):
                    try:
                        res = f.result()
                        if res:
                            candidates.append(res)
                    except Exception:
                        pass

        if not candidates:
            self.store.add_log("cms", "详情解析", "failed", f"「{title}」上游详情未返回数据 (src={src_key})")
            return {"code": 1, "msg": "detail not found", "list": []}

        if block_adult and is_adult_content(candidates[0][1].get("vod_name", ""), candidates[0][1].get("type_name", "")):
            return {"code": 1, "msg": "blocked adult", "list": []}

        probe_tasks = []
        raw_direct_fallback: List[Tuple[str, str]] = []
        for s, item in candidates:
            lines = parse_cms_play_lines(item.get("vod_play_from", ""), item.get("vod_play_url", ""))
            for flag, eps in lines[:2]:
                if is_direct_stream_url(eps[0][1]):
                    probe_tasks.append((s, flag, eps))
                    rewritten = "#".join(f"{en}${self._rewrite_play_url(eu, s['key'], base, enable_proxy)}" for en, eu in eps)
                    raw_direct_fallback.append((f"{s['name']}-{flag}", rewritten))

        verified_strict: List[Tuple[int, float, int, str, str]] = []
        verified_playable_unknown: List[Tuple[int, float, int, str, str]] = []

        def _probe_line(task):
            s, flag, eps = task
            pr = probe_url(
                eps[0][1],
                source_key=s["key"],
                headers=s.get("headers"),
                mode="warm" if (enable_proxy and warm_seg) else "light",
                enable_ad_filter=enable_ad,
                min_vod_duration_sec=min_dur,
                timeout=timeout,
            )
            return s, flag, eps, pr

        # Early-return racing: return as soon as we have 2 fast 1080P lines (or 1 fast 1080P after 1.3s)
        t_race_start = time.time()
        pool = ThreadPoolExecutor(max_workers=6)
        try:
            futs = [pool.submit(_probe_line, t) for t in probe_tasks[:8]]
            try:
                for f in as_completed(futs, timeout=2.5):
                    try:
                        s, flag, eps, pr = f.result()
                        if not pr.playable:
                            continue
                        if pr.ads_removed > 0:
                            self.store.add_ads_removed(s["key"], pr.ads_removed)
                        rewritten_eps = [
                            f"{ep_name}${self._rewrite_play_url(ep_url, s['key'], base, enable_proxy)}"
                            for ep_name, ep_url in eps
                        ]
                        src_spd = float(s.get("avg_speed_kbps") or 0)
                        spd_txt = f" {src_spd/1024:.1f}M/s" if src_spd >= 1024 else ""
                        if _quality_passes(pr.quality.tier, strict_1080p):
                            label = f"{s['name']}-{pr.quality.tier}({pr.latency_ms}ms{spd_txt})"
                            verified_strict.append((-pr.quality.tier_rank, -src_spd, pr.latency_ms, label, "#".join(rewritten_eps)))
                        elif pr.quality.tier == "UNKNOWN":
                            label = f"{s['name']}-极速({pr.latency_ms}ms{spd_txt})"
                            verified_playable_unknown.append((0, -src_spd, pr.latency_ms, label, "#".join(rewritten_eps)))
                        # Early exit once we already have 2 verified 1080P lines or 1 after 1.3s
                        if len(verified_strict) >= 2 or (len(verified_strict) >= 1 and (time.time() - t_race_start) >= 1.3):
                            break
                    except Exception:
                        pass
            except Exception:
                pass
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

        verified_strict.sort(key=lambda x: (x[0], x[1], x[2]))
        verified_playable_unknown.sort(key=lambda x: (x[1], x[2]))

        base_item = dict(candidates[0][1])
        # CRITICAL: match requested vod_id so TVBox binds detail correctly!
        base_item["vod_id"] = req_id
        base_item["vod_pic"] = fix_pic_url(base_item.get("vod_pic", ""), candidates[0][0]["api_url"])

        chosen = verified_strict if verified_strict else verified_playable_unknown
        if chosen:
            base_item["vod_play_from"] = "$$$".join(x[3] for x in chosen)
            base_item["vod_play_url"] = "$$$".join(x[4] for x in chosen)
            base_item["vod_remarks"] = f"已优选 {len(chosen)} 条极速线路"
            self.store.add_log("cms", "详情选源", "ready_1080p", f"「{title}」早退竞速命中 {len(chosen)} 条线路 (1080P={len(verified_strict)})")
        elif raw_direct_fallback:
            base_item["vod_play_from"] = "$$$".join(x[0] for x in raw_direct_fallback[:3])
            base_item["vod_play_url"] = "$$$".join(x[1] for x in raw_direct_fallback[:3])
            base_item["vod_remarks"] = "实时探流超时，已回退直连去广线路"
            self.store.add_log("cms", "详情选源", "low_res", f"「{title}」探流未命中1080P，回退 {min(3, len(raw_direct_fallback))} 条直链")

        resp_obj = {"code": 1, "msg": "ok", "list": [base_item]}
        if len(self._detail_cache) > 128:
            self._detail_cache.clear()
        self._detail_cache[cache_key] = (time.time() + 300.0, resp_obj)
        return resp_obj
