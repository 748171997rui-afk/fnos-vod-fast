#!/usr/bin/env python3
"""
SQLite persistence for sources, Summer-Tv style Bayesian quality scoring,
30-day half-life decay, tiered circuit breaker, settings, and probe logs.
"""

from contextlib import contextmanager
import json
import math
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse


HALF_LIFE_SEC = 30.0 * 24 * 3600
UNKNOWN_MS = 3000.0
SPEED_SCALE_MS = 8000.0

COOLDOWN_STEP1_SEC = 30 * 60       # 3 consecutive fails -> 30m
COOLDOWN_STEP2_SEC = 3 * 3600      # 4..5 consecutive fails -> 3h
COOLDOWN_STEP3_SEC = 12 * 3600     # >=6 consecutive fails -> 12h

DEFAULT_SETTINGS: Dict[str, Any] = {
    "strict_1080p": False,         # True: only >=1080P; False: prefer 1080P, allow fast 720P
    "auto_delete_failed": False,   # v2.4: Demote-only by default (only pure adult/MV junk sites auto-deleted)
    "block_adult": True,           # Filter adult categories, titles, and sources
    "enable_ad_filter": True,      # HLS strong-evidence ad removal
    "enable_m3u8_proxy": True,     # Proxy M3U8 text through NAS for ad removal + warm first segment
    "enable_warm_first_seg": True, # Pre-warm first .ts segment into NAS RAM for instant playback
    "enable_lan_accelerator": True,# v2.0 LAN full-segment sliding-window prefetch + Keep-Alive proxy
    "enable_full_disk_cache": True,# v2.0 Background full-episode + next-episode disk LRU cache (/vol2)
    "enable_nightly_movie_cache": True, # v2.2 Nightly 03:00 AM full-movie pre-download of Douban Top hot movies into /vol2
    "nightly_movie_count": 2,      # v2.2 Number of Douban Top hot movies to pre-cache at 03:00 AM
    "disk_cache_gb": 30,           # v2.4.2 Disk LRU cache cap in GB (30GB on /vol2 WD Purple)
    "enable_douban_home": True,    # Use Douban hot movie/TV wall on home page
    "target_1080p_count": 100,     # Initial deduplicated source pool target (100 sources)
    "top_fast_limit": 15,          # Active Top N fastest sources (default 15)
    "github_max_sources": 100,     # Max sources per GitHub crawl round
    "daily_scan_hour": 2,          # Daily full scan hour (02:00 local time)
    "probe_timeout_sec": 6.0,      # HTTP probe timeout (6s tolerates evening-peak TLS handshakes)
    "min_speed_kbps": 400,         # v2.4: 400KB/s single-thread floor (1.2MB/s+ with 3-thread /vol2 sliding window)
    "max_seek_ms": 0,              # Optional max seek latency (ms); 0 = rank by seek speed without hard drop
    "min_vod_duration_sec": 90,    # Block fake short VOD clips (<90s)
    "public_base_url": "",         # Optional override e.g. https://tv.rui.kdns.fr
    "access_token": "",            # Optional token to protect Web UI & APIs on public internet
    "remote_sub_urls": [],         # v2.4: Custom remote TVBox/CMS subscription URLs synced daily
}

# Built-in curated fast CMS presets (merged all 31 direct CMS sources from Summer-Tv)
PRESET_SOURCES = [
    {"key": "dyttzy", "name": "电影天堂", "api_url": "http://caiji.dyttzyapi.com/api.php/provide/vod/"},
    {"key": "bfzy", "name": "暴风资源", "api_url": "https://bfzyapi.com/api.php/provide/vod/"},
    {"key": "tyyszy", "name": "天涯资源", "api_url": "https://tyyszy.com/api.php/provide/vod/"},
    {"key": "ffzy", "name": "非凡影视", "api_url": "https://api.ffzyapi.com/api.php/provide/vod/"},
    {"key": "360zy", "name": "360资源", "api_url": "https://360zy.com/api.php/provide/vod/"},
    {"key": "maotaizy", "name": "茅台资源", "api_url": "https://caiji.maotaizy.cc/api.php/provide/vod/"},
    {"key": "wolong", "name": "卧龙资源", "api_url": "https://wolongzyw.com/api.php/provide/vod/"},
    {"key": "jisu", "name": "极速资源", "api_url": "https://jszyapi.com/api.php/provide/vod/"},
    {"key": "dbzy", "name": "豆瓣资源", "api_url": "https://dbzy.tv/api.php/provide/vod/"},
    {"key": "mozhua", "name": "魔爪资源", "api_url": "https://mozhuazy.com/api.php/provide/vod/"},
    {"key": "mdzy", "name": "魔都资源", "api_url": "https://www.mdzyapi.com/api.php/provide/vod/"},
    {"key": "zuid", "name": "最大资源", "api_url": "https://api.zuidapi.com/api.php/provide/vod/"},
    {"key": "yinghua", "name": "樱花资源", "api_url": "https://m3u8.apiyhzy.com/api.php/provide/vod/"},
    {"key": "wujin", "name": "无尽资源", "api_url": "https://api.wujinapi.me/api.php/provide/vod/"},
    {"key": "wwzy", "name": "旺旺短剧", "api_url": "https://wwzy.tv/api.php/provide/vod/"},
    {"key": "ikun", "name": "iKun资源", "api_url": "https://ikunzyapi.com/api.php/provide/vod/"},
    {"key": "lzzy", "name": "量子资源", "api_url": "https://cj.lziapi.com/api.php/provide/vod/"},
    {"key": "bdzy", "name": "百度资源", "api_url": "https://api.apibdzy.com/api.php/provide/vod/"},
    {"key": "hongniu", "name": "红牛资源", "api_url": "https://www.hongniuzy2.com/api.php/provide/vod/"},
    {"key": "xinlangaa", "name": "新浪资源", "api_url": "https://api.xinlangapi.com/xinlangapi.php/provide/vod/"},
    {"key": "ckzy", "name": "CK资源", "api_url": "https://ckzy.me/api.php/provide/vod/"},
    {"key": "ukuapi", "name": "U酷资源", "api_url": "https://api.ukuapi.com/api.php/provide/vod/"},
    {"key": "1080zyk", "name": "1080资源", "api_url": "https://api.1080zyku.com/inc/apijson.php/"},
    {"key": "hhzyapi", "name": "豪华资源", "api_url": "https://hhzyapi.com/api.php/provide/vod/"},
    {"key": "subocaiji", "name": "速博资源", "api_url": "https://subocaiji.com/api.php/provide/vod/"},
    {"key": "p2100", "name": "飘零资源", "api_url": "https://p2100.net/api.php/provide/vod/"},
    {"key": "aqyzy", "name": "爱奇艺资源", "api_url": "https://iqiyizyapi.com/api.php/provide/vod/"},
    {"key": "yzzy", "name": "优质资源", "api_url": "https://api.yzzy-api.com/inc/apijson.php/"},
    {"key": "rycj", "name": "如意资源", "api_url": "https://cj.rycjapi.com/api.php/provide/vod/"},
    {"key": "jinyingzy", "name": "金鹰点播", "api_url": "https://jinyingzy.com/api.php/provide/vod/"},
    {"key": "guangsuapi", "name": "光速资源", "api_url": "https://api.guangsuapi.com/api.php/provide/vod/"},
    # v2.3.0 expanded mainstream non-adult CMS pool (rich movie/TV/anime/kids libraries)
    {"key": "heimuer", "name": "黑木耳资源", "api_url": "https://json02.heimuer.xyz/api.php/provide/vod/"},
    {"key": "huaweiba", "name": "华为吧资源", "api_url": "https://hw8.live/api.php/provide/vod/"},
    {"key": "taopian", "name": "淘片资源", "api_url": "https://taopianapi.com/cjapi/sda/vod/json.html"},
    {"key": "niuniu", "name": "牛牛资源", "api_url": "https://api.niuniuzy.me/api.php/provide/vod/"},
    {"key": "yaya", "name": "丫丫资源", "api_url": "https://cj.yayazy.net/api.php/provide/vod/"},
    {"key": "huya", "name": "虎牙资源", "api_url": "https://www.huyaapi.com/api.php/provide/vod/"},
    {"key": "suoni", "name": "索尼资源", "api_url": "https://suoniapi.com/api.php/provide/vod/"},
    {"key": "kuaiche", "name": "快车资源", "api_url": "https://caiji.kuaichezy.org/api.php/provide/vod/"},
    {"key": "shandian", "name": "闪电资源", "api_url": "https://sdzyapi.com/api.php/provide/vod/"},
    {"key": "qihu", "name": "奇虎资源", "api_url": "https://caiji.qhzyapi.com/api.php/provide/vod/"},
    {"key": "xinma", "name": "新马资源", "api_url": "https://api.xinlangapi.com/xinlangapi.php/provide/vod/at/json"},
    {"key": "piaohua", "name": "飘花资源", "api_url": "http://www.ahjshen.com:8090/api.php/provide/vod/"},
    {"key": "feisu", "name": "飞速资源", "api_url": "https://www.feisuzyapi.com/api.php/provide/vod/"},
    {"key": "xigua", "name": "西瓜资源", "api_url": "https://caiji.xgzyapi.com/api.php/provide/vod/"},
    {"key": "kuaikan", "name": "快看资源", "api_url": "https://kuaikan-api.com/api.php/provide/vod/"},
    {"key": "tiankong", "name": "天空资源", "api_url": "https://api.tiankongapi.com/api.php/provide/vod/"},
    {"key": "okzy", "name": "OK资源", "api_url": "https://okzyw9.com/api.php/provide/vod/"},
    {"key": "modu2", "name": "魔都备用", "api_url": "https://caiji.moduapi.cc/api.php/provide/vod/"},
    {"key": "jisu_json", "name": "极速JSON", "api_url": "https://jszyapi.com/api.php/provide/vod/at/json"},
    {"key": "dyttzy_tv", "name": "天堂资源", "api_url": "https://dyttzy.tv/api.php/provide/vod/"},
    {"key": "sanjiu", "name": "39影视", "api_url": "https://www.394tv.com/api.php/provide/vod/"},
]


_MULTI_PART_TLDS = ("com.cn", "net.cn", "org.cn", "gov.cn", "co.uk", "com.hk", "com.tw")


def extract_root_domain(api_url: str) -> str:
    """Extract eTLD+1 root domain (e.g. cj.ffzyapi.com -> ffzyapi.com) for mirror grouping & Top-N dedup."""
    host = (urlparse((api_url or "").strip()).hostname or "").lower().strip(".")
    if not host:
        return ""
    # IPv4 / localhost stay verbatim
    if all(ch.isdigit() or ch == "." for ch in host) or "." not in host:
        return host
    for tld in _MULTI_PART_TLDS:
        if host.endswith("." + tld):
            parts = host[: -(len(tld) + 1)].split(".")
            return f"{parts[-1]}.{tld}" if parts else host
    parts = host.split(".")
    return ".".join(parts[-2:]) if len(parts) >= 2 else host


def calc_decay(age_sec: float) -> float:
    if age_sec <= 0:
        return 1.0
    return math.pow(0.5, age_sec / HALF_LIFE_SEC)


def calc_quality_score(
    success: float,
    fail: float,
    avg_ms: float,
    fhd_cnt: int,
    hd_cnt: int,
    sd_cnt: int,
    cool_until: float,
    now: float,
    avg_speed_kbps: float = 0.0,
    seek_ms: float = 0.0,
    avg_seg_sec: float = 0.0,
    peak_speed_kbps: float = 0.0,
    stable_days: float = 0.0,
) -> float:
    """5D score: Bayesian success * TTFB + evening-peak-weighted bandwidth + seek + 1080P/720P + long-term stability."""
    rate = (success + 1.0) / (success + fail + 2.0)
    ms = avg_ms if avg_ms > 0 else UNKNOWN_MS
    base = rate / (1.0 + ms / SPEED_SCALE_MS)

    # Evening-peak weighted bandwidth (2x weight for 19:30-23:00 peak speed when measured)
    eff_speed = avg_speed_kbps
    if peak_speed_kbps > 0:
        eff_speed = (peak_speed_kbps * 2.0 + avg_speed_kbps) / 3.0 if avg_speed_kbps > 0 else peak_speed_kbps

    bw_adj = 0.0
    if eff_speed > 0:
        if eff_speed < 350:
            bw_adj = -0.12
        else:
            bw_adj = min(0.22, (math.log2(eff_speed / 350.0)) * 0.07)

    # Seek factor: fast mid-segment seek (<=500ms) + short segment duration (<=6s)
    seek_adj = 0.0
    if seek_ms > 0:
        seek_adj += max(-0.08, min(0.08, (800.0 - seek_ms) / 8000.0))
    if avg_seg_sec > 0:
        if avg_seg_sec <= 6.5:
            seek_adj += 0.04
        elif avg_seg_sec >= 12.0:
            seek_adj -= 0.04

    total_q = fhd_cnt + hd_cnt + sd_cnt
    q_adj = 0.0
    if total_q > 0:
        q_adj = ((fhd_cnt * 1.2 + hd_cnt * 0.35 - sd_cnt * 1.2) / (total_q + 4.0)) * 0.08

    # Long-term stability bonus: up to +0.08 for sources that stay healthy for 7+ days
    stab_adj = min(0.08, max(0.0, stable_days) * (0.08 / 7.0))

    score = max(0.01, base + bw_adj + seek_adj + q_adj + stab_adj)
    if cool_until > now:
        score *= 0.25
    return round(score, 4)


class Store:
    def __init__(self, data_dir: str):
        os.makedirs(data_dir, exist_ok=True)
        self.db_path = os.path.join(data_dir, "vod_fast.db")
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _conn(self):
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._lock, self._conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS sources (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    key TEXT UNIQUE NOT NULL,
                    name TEXT NOT NULL,
                    api_url TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    headers_json TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL DEFAULT 'pending',
                    success_decayed REAL NOT NULL DEFAULT 0.0,
                    fail_decayed REAL NOT NULL DEFAULT 0.0,
                    avg_latency_ms REAL NOT NULL DEFAULT 0.0,
                    fhd_count INTEGER NOT NULL DEFAULT 0,
                    hd_count INTEGER NOT NULL DEFAULT 0,
                    sd_count INTEGER NOT NULL DEFAULT 0,
                    consecutive_fails INTEGER NOT NULL DEFAULT 0,
                    cool_until REAL NOT NULL DEFAULT 0.0,
                    last_stat_at REAL NOT NULL DEFAULT 0.0,
                    last_checked_at REAL NOT NULL DEFAULT 0.0,
                    last_resolution TEXT NOT NULL DEFAULT '',
                    last_tier TEXT NOT NULL DEFAULT 'UNKNOWN',
                    last_error TEXT NOT NULL DEFAULT '',
                    sample_title TEXT NOT NULL DEFAULT '',
                    ads_removed_total INTEGER NOT NULL DEFAULT 0,
                    avg_speed_kbps REAL NOT NULL DEFAULT 0.0,
                    seek_latency_ms REAL NOT NULL DEFAULT 0.0,
                    avg_seg_sec REAL NOT NULL DEFAULT 0.0,
                    created_at REAL NOT NULL DEFAULT 0.0
                );

                CREATE TABLE IF NOT EXISTS settings (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS check_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    source_key TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    latency_ms INTEGER NOT NULL DEFAULT 0,
                    resolution TEXT NOT NULL DEFAULT '',
                    ads_removed INTEGER NOT NULL DEFAULT 0,
                    message TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS proxy_tokens (
                    token TEXT PRIMARY KEY,
                    url TEXT NOT NULL,
                    source_key TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL DEFAULT '',
                    ep_name TEXT NOT NULL DEFAULT '',
                    total_eps INTEGER NOT NULL DEFAULT 1,
                    backups_json TEXT NOT NULL DEFAULT '[]',
                    updated_at REAL NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS watched_title_sources (
                    norm_title TEXT NOT NULL,
                    source_key TEXT NOT NULL,
                    title TEXT NOT NULL,
                    source_name TEXT NOT NULL DEFAULT '',
                    api_url TEXT NOT NULL,
                    raw_vod_id TEXT NOT NULL DEFAULT '',
                    updated_at REAL NOT NULL DEFAULT 0,
                    PRIMARY KEY (norm_title, source_key)
                );
                """
            )
            # Seamless schema migration for existing v1.0-v1.3 databases
            existing_cols = {r["name"] for r in conn.execute("PRAGMA table_info(sources)").fetchall()}
            for col_name, col_def in (
                ("avg_speed_kbps", "REAL NOT NULL DEFAULT 0.0"),
                ("seek_latency_ms", "REAL NOT NULL DEFAULT 0.0"),
                ("avg_seg_sec", "REAL NOT NULL DEFAULT 0.0"),
                ("peak_speed_kbps", "REAL NOT NULL DEFAULT 0.0"),
                ("stable_days", "REAL NOT NULL DEFAULT 0.0"),
            ):
                if col_name not in existing_cols:
                    conn.execute(f"ALTER TABLE sources ADD COLUMN {col_name} {col_def}")
            for k, v in DEFAULT_SETTINGS.items():
                conn.execute(
                    "INSERT OR IGNORE INTO settings (k, v) VALUES (?, ?)",
                    (k, json.dumps(v)),
                )

    # ---------------- Settings ----------------

    def get_settings(self) -> Dict[str, Any]:
        out = dict(DEFAULT_SETTINGS)
        with self._lock, self._conn() as conn:
            for row in conn.execute("SELECT k, v FROM settings"):
                try:
                    out[row["k"]] = json.loads(row["v"])
                except Exception:
                    out[row["k"]] = row["v"]
        return out

    def update_settings(self, patch: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock, self._conn() as conn:
            for k, v in patch.items():
                if k in DEFAULT_SETTINGS:
                    conn.execute(
                        "INSERT OR REPLACE INTO settings (k, v) VALUES (?, ?)",
                        (k, json.dumps(v)),
                    )
        return self.get_settings()

    # ---------------- Sources ----------------

    def list_sources(self) -> List[Dict[str, Any]]:
        now = time.time()
        with self._lock, self._conn() as conn:
            rows = conn.execute("SELECT * FROM sources ORDER BY id ASC").fetchall()
        result = []
        for r in rows:
            d = dict(r)
            k = calc_decay(now - d["last_stat_at"]) if d["last_stat_at"] > 0 else 1.0
            d["score"] = calc_quality_score(
                d["success_decayed"] * k,
                d["fail_decayed"] * k,
                d["avg_latency_ms"],
                d["fhd_count"],
                d["hd_count"],
                d["sd_count"],
                d["cool_until"],
                now,
                avg_speed_kbps=d.get("avg_speed_kbps") or 0.0,
                seek_ms=d.get("seek_latency_ms") or 0.0,
                avg_seg_sec=d.get("avg_seg_sec") or 0.0,
                peak_speed_kbps=d.get("peak_speed_kbps") or 0.0,
                stable_days=d.get("stable_days") or 0.0,
            )
            d["root_domain"] = extract_root_domain(d.get("api_url") or "")
            d["is_circuit_open"] = d["cool_until"] > now
            d["cool_remaining_sec"] = max(0, int(d["cool_until"] - now))
            try:
                d["headers"] = json.loads(d["headers_json"] or "{}")
            except Exception:
                d["headers"] = {}
            result.append(d)
        result.sort(key=lambda x: (-int(x["enabled"]), x["is_circuit_open"], -x["score"], x["id"]))
        return result

    def get_source(self, source_key: str) -> Optional[Dict[str, Any]]:
        for s in self.list_sources():
            if s["key"] == source_key:
                return s
        return None

    def upsert_source(self, key: str, name: str, api_url: str, headers: Optional[Dict[str, str]] = None, enabled: bool = True) -> Dict[str, Any]:
        key = key.strip()
        name = name.strip() or key
        api_url = api_url.strip()
        hdr_json = json.dumps(headers or {}, ensure_ascii=False)
        now = time.time()
        with self._lock, self._conn() as conn:
            existing = conn.execute(
                "SELECT key FROM sources WHERE key = ? OR rtrim(lower(api_url), '/') = rtrim(lower(?), '/')",
                (key, api_url),
            ).fetchone()
            if existing:
                key = existing["key"]
                conn.execute(
                    "UPDATE sources SET name=?, api_url=?, headers_json=?, enabled=? WHERE key=?",
                    (name, api_url, hdr_json, 1 if enabled else 0, key),
                )
            else:
                conn.execute(
                    "INSERT INTO sources (key, name, api_url, enabled, headers_json, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (key, name, api_url, 1 if enabled else 0, hdr_json, now),
                )
        return self.get_source(key)  # type: ignore

    def set_source_enabled(self, source_key: str, enabled: bool) -> bool:
        with self._lock, self._conn() as conn:
            cur = conn.execute("UPDATE sources SET enabled=? WHERE key=?", (1 if enabled else 0, source_key))
            return cur.rowcount > 0

    def reset_circuit(self, source_key: str) -> bool:
        with self._lock, self._conn() as conn:
            cur = conn.execute(
                "UPDATE sources SET consecutive_fails=0, cool_until=0, status='pending' WHERE key=?",
                (source_key,),
            )
            return cur.rowcount > 0

    def delete_source(self, source_key: str) -> bool:
        with self._lock, self._conn() as conn:
            cur = conn.execute("DELETE FROM sources WHERE key=?", (source_key,))
            return cur.rowcount > 0

    def delete_failed_sources(self) -> int:
        with self._lock, self._conn() as conn:
            cur = conn.execute("DELETE FROM sources WHERE status IN ('failed', 'circuit_open')")
            return cur.rowcount

    def count_ready_1080p(self) -> int:
        strict = bool(self.get_settings().get("strict_1080p", True))
        sql = (
            "SELECT COUNT(*) AS cnt FROM sources WHERE enabled=1 AND status='ready_1080p'"
            if strict
            else "SELECT COUNT(*) AS cnt FROM sources WHERE enabled=1 AND status IN ('ready_1080p', 'ready_720p')"
        )
        with self._lock, self._conn() as conn:
            row = conn.execute(sql).fetchone()
            return int(row["cnt"]) if row else 0

    def add_log(
        self,
        source_key: str,
        source_name: str,
        status: str,
        message: str,
        latency_ms: int = 0,
        resolution: str = "",
        ads_removed: int = 0,
    ) -> None:
        now = time.time()
        with self._lock, self._conn() as conn:
            conn.execute(
                """
                INSERT INTO check_logs (ts, source_key, source_name, status, latency_ms, resolution, ads_removed, message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (now, source_key, source_name, status, int(latency_ms), resolution, int(ads_removed), message[:300]),
            )
            conn.execute(
                "DELETE FROM check_logs WHERE id NOT IN (SELECT id FROM check_logs ORDER BY id DESC LIMIT 300)"
            )

    def clear_logs(self) -> None:
        with self._lock, self._conn() as conn:
            conn.execute("DELETE FROM check_logs")

    def record_probe_result(
        self,
        source_key: str,
        ok: bool,
        latency_ms: int = 0,
        tier: str = "UNKNOWN",
        resolution: str = "",
        sample_title: str = "",
        ads_removed: int = 0,
        error: str = "",
        strict_1080p: bool = True,
        auto_delete_failed: bool = False,
        speed_kbps: float = 0.0,
        seek_latency_ms: int = 0,
        avg_seg_sec: float = 0.0,
        force_delete: bool = False,
        is_peak_hour: bool = False,
    ) -> None:
        now = time.time()
        with self._lock, self._conn() as conn:
            row = conn.execute("SELECT * FROM sources WHERE key=?", (source_key,)).fetchone()
            if not row:
                return
            k = calc_decay(now - row["last_stat_at"]) if row["last_stat_at"] > 0 else 1.0
            s_val = row["success_decayed"] * k
            f_val = row["fail_decayed"] * k
            avg_ms = row["avg_latency_ms"]
            avg_spd = row["avg_speed_kbps"] if "avg_speed_kbps" in row.keys() else 0.0
            avg_seek = row["seek_latency_ms"] if "seek_latency_ms" in row.keys() else 0.0
            seg_sec = row["avg_seg_sec"] if "avg_seg_sec" in row.keys() else 0.0
            peak_spd = row["peak_speed_kbps"] if "peak_speed_kbps" in row.keys() else 0.0
            stable_d = row["stable_days"] if "stable_days" in row.keys() else 0.0
            fhd = row["fhd_count"]
            hd = row["hd_count"]
            sd = row["sd_count"]
            cf = row["consecutive_fails"]
            cool_until = row["cool_until"]
            ads_total = row["ads_removed_total"] + max(0, ads_removed)

            if ok:
                s_val += 1.0
                cf = 0
                cool_until = 0.0
                if latency_ms > 0:
                    avg_ms = latency_ms if avg_ms <= 0 else (avg_ms * 0.7 + latency_ms * 0.3)
                if speed_kbps > 0:
                    avg_spd = speed_kbps if avg_spd <= 0 else (avg_spd * 0.6 + speed_kbps * 0.4)
                    if is_peak_hour:
                        peak_spd = speed_kbps if peak_spd <= 0 else (peak_spd * 0.5 + speed_kbps * 0.5)
                if seek_latency_ms > 0:
                    avg_seek = seek_latency_ms if avg_seek <= 0 else (avg_seek * 0.6 + seek_latency_ms * 0.4)
                if avg_seg_sec > 0:
                    seg_sec = avg_seg_sec
                # Accumulate stability days (cap increment per check at 1.0 day)
                if row["last_checked_at"] > 0:
                    delta_days = min(1.0, max(0.05, (now - row["last_checked_at"]) / 86400.0))
                    stable_d = min(30.0, stable_d + delta_days)
                else:
                    stable_d = max(stable_d, 0.2)
                if tier in ("1080P", "4K"):
                    fhd += 1
                    status = "ready_1080p"
                elif tier == "720P":
                    hd += 1
                    status = "low_res" if strict_1080p else "ready_720p"
                elif tier == "SD":
                    sd += 1
                    status = "low_res"
                else:
                    status = "ready_unknown"
            else:
                f_val += 1.0
                cf += 1
                stable_d = max(0.0, stable_d * 0.5)
                if cf >= 6:
                    cool_until = now + COOLDOWN_STEP3_SEC
                elif cf >= 4:
                    cool_until = now + COOLDOWN_STEP2_SEC
                elif cf >= 3:
                    cool_until = now + COOLDOWN_STEP1_SEC
                status = "circuit_open" if cool_until > now else "failed"

            if not ok and (force_delete or auto_delete_failed):
                conn.execute("DELETE FROM sources WHERE key=?", (source_key,))
                conn.execute(
                    """
                    INSERT INTO check_logs (ts, source_key, source_name, status, latency_ms, resolution, ads_removed, message)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (now, source_key, row["name"], "deleted_failed", int(latency_ms), "", 0, f"探测失败已自动删除: {error[:200]}"),
                )
                conn.execute(
                    "DELETE FROM check_logs WHERE id NOT IN (SELECT id FROM check_logs ORDER BY id DESC LIMIT 200)"
                )
                return

            conn.execute(
                """
                UPDATE sources
                SET status=?, success_decayed=?, fail_decayed=?, avg_latency_ms=?,
                    fhd_count=?, hd_count=?, sd_count=?, consecutive_fails=?, cool_until=?,
                    last_stat_at=?, last_checked_at=?, last_resolution=?, last_tier=?,
                    last_error=?, sample_title=?, ads_removed_total=?,
                    avg_speed_kbps=?, seek_latency_ms=?, avg_seg_sec=?,
                    peak_speed_kbps=?, stable_days=?
                WHERE key=?
                """,
                (
                    status,
                    s_val,
                    f_val,
                    avg_ms,
                    fhd,
                    hd,
                    sd,
                    cf,
                    cool_until,
                    now,
                    now,
                    resolution or row["last_resolution"],
                    tier if ok else row["last_tier"],
                    "" if ok else error[:240],
                    sample_title or row["sample_title"],
                    ads_total,
                    avg_spd,
                    avg_seek,
                    seg_sec,
                    peak_spd,
                    stable_d,
                    source_key,
                ),
            )
            spd_msg = f"速度 {speed_kbps/1024:.2f}MB/s" if speed_kbps >= 1024 else (f"速度 {int(speed_kbps)}KB/s" if speed_kbps > 0 else "")
            seek_msg = f"拖条 {seek_latency_ms}ms" if seek_latency_ms > 0 else ""
            ok_msg = " · ".join(x for x in ("OK", spd_msg, seek_msg) if x)
            conn.execute(
                """
                INSERT INTO check_logs (ts, source_key, source_name, status, latency_ms, resolution, ads_removed, message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now,
                    source_key,
                    row["name"],
                    status,
                    int(latency_ms),
                    resolution,
                    int(ads_removed),
                    ok_msg if ok else error[:240],
                ),
            )
            # Keep last 200 logs
            conn.execute(
                "DELETE FROM check_logs WHERE id NOT IN (SELECT id FROM check_logs ORDER BY id DESC LIMIT 200)"
            )

    def add_ads_removed(self, source_key: str, count: int) -> None:
        if count <= 0 or not source_key:
            return
        with self._lock, self._conn() as conn:
            conn.execute(
                "UPDATE sources SET ads_removed_total = ads_removed_total + ? WHERE key=?",
                (int(count), source_key),
            )

    def recent_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock, self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM check_logs ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------------- Persistent Proxy Tokens (v2.2.4 restart/expiry fallback) ----------------

    def save_proxy_tokens_batch(self, items: List[Any]) -> None:
        """Persist (token, url, source_key, title, ep_name, total_eps, backups_list) for restart/expiry revival."""
        if not items:
            return
        now = time.time()
        rows = []
        for tok, url, skey, title, ep_name, total_eps, backups in items:
            if not tok or not url:
                continue
            rows.append(
                (
                    tok,
                    url,
                    skey or "",
                    (title or "")[:120],
                    (ep_name or "")[:60],
                    max(1, int(total_eps or 1)),
                    json.dumps(backups or [], ensure_ascii=False),
                    now,
                )
            )
        if not rows:
            return
        with self._lock, self._conn() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO proxy_tokens
                (token, url, source_key, title, ep_name, total_eps, backups_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            cnt = conn.execute("SELECT COUNT(*) AS c FROM proxy_tokens").fetchone()["c"]
            if cnt > 1200:
                conn.execute(
                    "DELETE FROM proxy_tokens WHERE token NOT IN (SELECT token FROM proxy_tokens ORDER BY updated_at DESC LIMIT 1000)"
                )

    def get_proxy_token(self, token: str) -> Optional[Dict[str, Any]]:
        if not token:
            return None
        with self._lock, self._conn() as conn:
            row = conn.execute("SELECT * FROM proxy_tokens WHERE token=?", (token,)).fetchone()
        if not row:
            return None
        d = dict(row)
        try:
            raw_b = json.loads(d.get("backups_json") or "[]")
            d["backups"] = [(str(x[0]), str(x[1])) for x in raw_b if isinstance(x, (list, tuple)) and len(x) >= 2]
        except Exception:
            d["backups"] = []
        return d

    # ---------------- Title -> Original Source Memory (v2.4.1 revival) ----------------

    def record_title_sources_batch(self, items: List[Any]) -> None:
        """Persist (norm_title, source_key, title, source_name, api_url, raw_vod_id) for future search/play revival."""
        if not items:
            return
        now = time.time()
        rows = []
        for norm_t, skey, title, sname, api_url, raw_id in items:
            if not norm_t or not skey or not api_url:
                continue
            rows.append((norm_t[:120], skey[:40], (title or "")[:120], (sname or skey)[:60], api_url.strip(), str(raw_id or "")[:64], now))
        if not rows:
            return
        with self._lock, self._conn() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO watched_title_sources
                (norm_title, source_key, title, source_name, api_url, raw_vod_id, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            cnt = conn.execute("SELECT COUNT(*) AS c FROM watched_title_sources").fetchone()["c"]
            if cnt > 2500:
                conn.execute(
                    "DELETE FROM watched_title_sources WHERE rowid NOT IN (SELECT rowid FROM watched_title_sources ORDER BY updated_at DESC LIMIT 2000)"
                )

    def find_title_sources(self, norm_query: str, limit: int = 8) -> List[Dict[str, Any]]:
        """Lookup remembered original sources for an exact or partial normalized title."""
        q = (norm_query or "").strip().lower()
        if not q:
            return []
        with self._lock, self._conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM watched_title_sources
                WHERE norm_title = ? OR norm_title LIKE ?
                ORDER BY (CASE WHEN norm_title = ? THEN 0 ELSE 1 END), updated_at DESC
                LIMIT ?
                """,
                (q, f"%{q}%", q, max(1, int(limit))),
            ).fetchall()
        return [dict(r) for r in rows]
