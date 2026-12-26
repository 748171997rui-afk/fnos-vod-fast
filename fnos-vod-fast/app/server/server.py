#!/usr/bin/env python3
"""
Zero-dependency HTTP server, tokenized M3U8 ad-filter & warm-segment proxy gateway,
and Web management API for fnos-vod-fast.
"""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import signal
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

from aggregator import VodAggregator
from db import PRESET_SOURCES, Store, extract_root_domain
from disk_cache import LanStreamAccelerator
from hls_filter import filter_playlist, is_master_playlist, select_best_variant
from stream_probe import http_fetch_bytes, probe_url
from warm_cache import WARM_CACHE


class AppContext:
    def __init__(self, data_dir: str, www_dir: str):
        self.store = Store(data_dir)
        self.aggregator = VodAggregator(self.store)
        settings = self.store.get_settings()
        self.lan_accel = LanStreamAccelerator(data_dir, max_disk_gb=float(settings.get("disk_cache_gb", 10) or 10))
        self.lan_accel.set_next_ep_resolver(self._resolve_next_ep_for_disk)
        self.aggregator.set_lan_accel(self.lan_accel)
        self.www_dir = www_dir
        self.aggregator.start_scheduler()

    def _resolve_next_ep_for_disk(self, nxt_url: str, source_key: str):
        """Fetch & ad-filter Episode N+1 M3U8 so P2 can cache the entire next episode onto /vol2."""
        try:
            settings = self.store.get_settings()
            enable_ad = bool(settings.get("enable_ad_filter", True))
            warmed = WARM_CACHE.get_warmed(nxt_url, evict_large=False)
            if warmed:
                media_url = warmed.final_url or nxt_url
                raw_text = warmed.data.decode("utf-8", errors="ignore")
            else:
                fetched = http_fetch_bytes(nxt_url, max_bytes=512 * 1024, timeout=4.5)
                if not fetched:
                    return None
                media_url, ct, raw_bytes = fetched
                raw_text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
                if is_master_playlist(raw_text):
                    sub_url = select_best_variant(raw_text, media_url, prefer_1080p=True)
                    if sub_url:
                        sub = http_fetch_bytes(sub_url, max_bytes=512 * 1024, timeout=4.5)
                        if sub:
                            media_url, ct, raw_bytes = sub
                            raw_text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
                WARM_CACHE.put_warmed(nxt_url, ct or "application/vnd.apple.mpegurl", raw_bytes, keep_on_read=True, final_url=media_url)
            res = filter_playlist(raw_text, media_url, source_key=source_key, enable_filter=enable_ad)
            if res.seg_urls:
                self.store.add_log("prewarm", source_key or "追剧缓存", "info", f"当前集已落盘，后台开始将下一集整集（{len(res.seg_urls)}片）缓存至 /vol2")
                return res.seg_urls, res.key_urls
        except Exception:
            pass
        return None


def _parse_tvbox_import(raw_text: str) -> List[Dict[str, Any]]:
    """Parse TVBox JSON / line-separated CMS URLs into source dicts."""
    text = (raw_text or "").strip()
    if not text:
        return []
    # Strip // single-line comments sometimes present in TVBox JSONs
    cleaned = re.sub(r"(?m)^\s*//.*$", "", text)
    items: List[Dict[str, Any]] = []
    try:
        obj = json.loads(cleaned)
        sites = obj.get("sites", []) if isinstance(obj, dict) else (obj if isinstance(obj, list) else [])
        for s in sites:
            if not isinstance(s, dict):
                continue
            api = str(s.get("api") or s.get("api_url") or "").strip()
            if not (api.startswith("http://") or api.startswith("https://")):
                continue
            key = str(s.get("key") or "").strip()
            name = str(s.get("name") or key or urlparse(api).netloc).strip()
            if not key:
                key = re.sub(r"[^a-zA-Z0-9_]+", "_", urlparse(api).netloc).strip("_")[:24] or f"src_{len(items)+1}"
            hdrs = s.get("header") or s.get("headers") or {}
            if not isinstance(hdrs, dict):
                hdrs = {}
            items.append({"key": key, "name": name, "api_url": api, "headers": hdrs})
        return items
    except Exception:
        pass

    # Fallback: line-by-line "name,url" or bare URL
    for idx, line in enumerate(text.splitlines(), 1):
        ln = line.strip()
        if not ln or ln.startswith("#"):
            continue
        if "," in ln and "http" in ln:
            parts = ln.split(",", 1)
            name, url = parts[0].strip(), parts[1].strip()
        else:
            url = ln
            name = urlparse(url).netloc or f"源{idx}"
        if url.startswith("http://") or url.startswith("https://"):
            key = re.sub(r"[^a-zA-Z0-9_]+", "_", urlparse(url).netloc).strip("_")[:24] or f"src_{idx}"
            items.append({"key": key, "name": name, "api_url": url, "headers": {}})
    return items


def make_handler(ctx: AppContext):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:
            # Keep logs concise
            pass

        def _base_url(self) -> str:
            host = self.headers.get("Host") or "127.0.0.1:18690"
            proto = (self.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip().lower()
            if not proto:
                cf_vis = self.headers.get("CF-Visitor") or ""
                if '"https"' in cf_vis.lower():
                    proto = "https"
            if proto not in ("http", "https"):
                proto = "http"
            return f"{proto}://{host}"

        def _is_external_request(self) -> bool:
            if self.headers.get("CF-Connecting-IP") or self.headers.get("CF-RAY"):
                return True
            host = (self.headers.get("Host") or "").split(":", 1)[0].lower()
            if not host or host in ("localhost", "127.0.0.1"):
                return False
            if host.startswith(("192.168.", "10.", "100.")) or host.endswith(".local"):
                return False
            if host.startswith("172."):
                try:
                    oct2 = int(host.split(".")[1])
                    if 16 <= oct2 <= 31:
                        return False
                except Exception:
                    pass
            return True

        def _check_auth(self, qs: Dict[str, str]) -> bool:
            required = (ctx.store.get_settings().get("access_token") or "").strip()
            if not required:
                return True
            got = (qs.get("token") or self.headers.get("X-Access-Token") or "").strip()
            if got == required:
                return True
            self._send_json({"error": "unauthorized: invalid or missing token"}, status=401)
            return False

        def _send_json(self, obj: Any, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)

        def _send_bytes(self, data: bytes, content_type: str, status: int = 200) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(data)

        def _read_json_body(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0 or length > 4 * 1024 * 1024:
                return {}
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except Exception:
                return {}

        def do_OPTIONS(self) -> None:
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_HEAD(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            if path.startswith("/proxy/m3u8"):
                self.send_response(200)
                self.send_header("Content-Type", "application/vnd.apple.mpegurl; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                return
            if path.startswith("/proxy/seg") or path.startswith("/proxy/s/"):
                self.send_response(200)
                self.send_header("Content-Type", "video/mp2t")
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}

            if path in ("/", "/index.html"):
                self._serve_index()
                return
            # Path-based token extraction: /api/t/<token>/cms... -> /api/cms...
            if path.startswith("/api/t/"):
                rest = path[len("/api/t/") :]
                if "/" in rest:
                    path_tok, tail = rest.split("/", 1)
                    qs.setdefault("token", path_tok)
                    path = "/api/" + tail
            if path == "/proxy/m3u8" or path.startswith("/proxy/m3u8/"):
                tok = qs.get("t", "")
                if not tok and path.startswith("/proxy/m3u8/"):
                    parts = path[len("/proxy/m3u8/") :].split("/")
                    tok = parts[0] if parts else ""
                self._handle_proxy_m3u8(tok)
                return
            if path.startswith("/proxy/s/"):
                parts = path[len("/proxy/s/") :].split("/")
                if len(parts) >= 2:
                    tok = parts[0]
                    try:
                        idx = int(parts[1].split(".", 1)[0])
                    except Exception:
                        idx = -1
                    self._handle_lan_seg(tok, idx)
                    return
                self._send_json({"error": "bad seg path"}, status=400)
                return
            if path.startswith("/proxy/k/"):
                parts = path[len("/proxy/k/") :].split("/")
                if len(parts) >= 2:
                    tok = parts[0]
                    try:
                        kidx = int(parts[1].split(".", 1)[0])
                    except Exception:
                        kidx = -1
                    self._handle_lan_key(tok, kidx)
                    return
                self._send_json({"error": "bad key path"}, status=400)
                return
            if path == "/proxy/seg" or path.startswith("/proxy/seg/"):
                tok = qs.get("t", "")
                if not tok and path.startswith("/proxy/seg/"):
                    parts = path[len("/proxy/seg/") :].split("/")
                    tok = parts[0] if parts else ""
                self._handle_proxy_seg(tok)
                return
            if path == "/proxy/key" or path.startswith("/proxy/key/"):
                tok = qs.get("t", "")
                if not tok and path.startswith("/proxy/key/"):
                    parts = path[len("/proxy/key/") :].split("/")
                    tok = parts[0] if parts else ""
                self._handle_proxy_key(tok)
                return

            if path == "/api/tvbox.json":
                cfg = ctx.aggregator.build_tvbox_config(self._base_url())
                self._send_json(cfg)
                return
            if path == "/api/cms" or path.startswith("/api/cms/site/"):
                if path.startswith("/api/cms/site/"):
                    site_key = path[len("/api/cms/site/") :].strip("/")
                    if site_key:
                        qs["site"] = site_key
                res = ctx.aggregator.handle_cms(qs, self._base_url())
                self._send_json(res)
                return

            if not self._check_auth(qs):
                return

            if path == "/api/dashboard":
                self._handle_dashboard()
                return
            if path == "/api/sources":
                self._send_json({"sources": ctx.store.list_sources()})
                return
            if path == "/api/logs":
                limit = int(qs.get("limit") or "80")
                self._send_json({"logs": ctx.store.recent_logs(min(limit, 300))})
                return

            self._send_json({"error": "not found"}, status=404)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
            if not self._check_auth(qs):
                return
            body = self._read_json_body()

            if path == "/api/sources":
                api_url = (body.get("api_url") or "").strip()
                name = (body.get("name") or "").strip()
                key = (body.get("key") or "").strip()
                if not api_url:
                    self._send_json({"error": "api_url is required"}, status=400)
                    return
                if not key:
                    key = re.sub(r"[^a-zA-Z0-9_]+", "_", urlparse(api_url).netloc).strip("_")[:24] or f"src_{int(time.time())}"
                src = ctx.store.upsert_source(key, name or key, api_url, body.get("headers") or {})
                self._send_json({"ok": True, "source": src})
                return

            if path == "/api/sources/presets":
                added = 0
                for p in PRESET_SOURCES:
                    ctx.store.upsert_source(p["key"], p["name"], p["api_url"])
                    added += 1
                self._send_json({"ok": True, "added": added, "sources": ctx.store.list_sources()})
                return

            if path == "/api/sources/import":
                raw_text = body.get("content") or ""
                remote_url = (body.get("url") or "").strip()
                if remote_url and not raw_text:
                    fetched = http_fetch_bytes(remote_url, max_bytes=2 * 1024 * 1024, timeout=8.0)
                    if not fetched:
                        self._send_json({"error": "无法下载远程配置地址"}, status=400)
                        return
                    raw_text = fetched[2].decode("utf-8", errors="ignore")
                items = _parse_tvbox_import(raw_text)
                for it in items:
                    ctx.store.upsert_source(it["key"], it["name"], it["api_url"], it.get("headers"))
                self._send_json({"ok": True, "imported": len(items), "sources": ctx.store.list_sources()})
                return

            if path == "/api/sources/test":
                key = (body.get("key") or "").strip()
                src = ctx.store.get_source(key)
                if not src:
                    self._send_json({"error": "source not found"}, status=404)
                    return
                updated = ctx.aggregator.probe_single_source(src)
                self._send_json({"ok": True, "source": updated})
                return

            if path == "/api/sources/toggle":
                key = (body.get("key") or "").strip()
                enabled = bool(body.get("enabled", True))
                ctx.store.set_source_enabled(key, enabled)
                self._send_json({"ok": True})
                return

            if path == "/api/sources/reset":
                key = (body.get("key") or "").strip()
                ctx.store.reset_circuit(key)
                self._send_json({"ok": True})
                return

            if path == "/api/scan" or path == "/api/league/recheck":
                threading.Thread(target=ctx.aggregator.recheck_top_and_promote, daemon=True).start()
                self._send_json({"ok": True, "scanning": True})
                return

            if path == "/api/league/init100":
                threading.Thread(target=ctx.aggregator.initialize_100_pool_and_rank, daemon=True).start()
                self._send_json({"ok": True, "scanning": True})
                return

            if path == "/api/discover":
                mode = (body.get("mode") or "all").strip().lower()
                if mode not in ("zoo", "github", "all"):
                    mode = "all"
                threading.Thread(target=ctx.aggregator.discover_and_screen, args=(mode,), daemon=True).start()
                self._send_json({"ok": True, "discovering": True, "mode": mode})
                return

            if path == "/api/discover/sync-subs":
                threading.Thread(target=ctx.aggregator.sync_remote_subscriptions, daemon=True).start()
                self._send_json({"ok": True, "started": True})
                return

            if path == "/api/sources/prune-failed":
                removed = ctx.store.delete_failed_sources()
                self._send_json({"ok": True, "removed": removed})
                return

            if path == "/api/cache/clear":
                removed = ctx.lan_accel.disk.clear_all()
                self._send_json({"ok": True, "removed_streams": removed})
                return

            if path == "/api/cache/prewarm-movies":
                max_m = body.get("max_movies")
                max_s = int(body.get("max_segments", 1200) or 1200)
                threading.Thread(
                    target=ctx.aggregator.prewarm_douban_movies_to_disk,
                    kwargs={"max_movies": max_m, "max_segments_per_movie": max_s},
                    daemon=True,
                ).start()
                self._send_json({"ok": True, "started": True})
                return

            if path == "/api/probe":
                url = (body.get("url") or "").strip()
                settings = ctx.store.get_settings()
                res = probe_url(
                    url,
                    mode="benchmark",
                    enable_ad_filter=bool(settings.get("enable_ad_filter", True)),
                    min_vod_duration_sec=int(settings.get("min_vod_duration_sec", 90)),
                    timeout=float(settings.get("probe_timeout_sec", 3.5)),
                )
                self._send_json(
                    {
                        "playable": res.playable,
                        "latency_ms": res.latency_ms,
                        "reason": res.reason,
                        "width": res.quality.width,
                        "height": res.quality.height,
                        "codec": res.quality.codec,
                        "tier": res.quality.tier,
                        "label": res.quality.label(),
                        "is_1080p": res.quality.is_1080p,
                        "is_hls": res.is_hls,
                        "is_encrypted": res.is_encrypted,
                        "ads_removed": res.ads_removed,
                        "ads_removed_sec": res.ads_removed_sec,
                        "ad_evidences": res.ad_evidences,
                        "total_duration_sec": res.total_duration_sec,
                        "speed_kbps": res.speed_kbps,
                        "seek_latency_ms": res.seek_latency_ms,
                        "avg_seg_sec": res.avg_seg_sec,
                    }
                )
                return

            self._send_json({"error": "not found"}, status=404)

        def do_PUT(self) -> None:
            parsed = urlparse(self.path)
            qs = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
            if not self._check_auth(qs):
                return
            if parsed.path == "/api/settings":
                body = self._read_json_body()
                updated = ctx.store.update_settings(body)
                if "disk_cache_gb" in updated:
                    ctx.lan_accel.disk.set_max_gb(float(updated.get("disk_cache_gb", 10) or 10))
                self._send_json({"ok": True, "settings": updated})
                return
            self._send_json({"error": "not found"}, status=404)

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            qs = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
            if not self._check_auth(qs):
                return
            if parsed.path == "/api/sources":
                key = (qs.get("key") or "").strip()
                if key:
                    ctx.store.delete_source(key)
                self._send_json({"ok": True})
                return
            if parsed.path == "/api/logs":
                ctx.store.clear_logs()
                self._send_json({"ok": True})
                return
            self._send_json({"error": "not found"}, status=404)

        # ---------------- Helpers ----------------

        def _serve_index(self) -> None:
            idx_path = os.path.join(self.server.ctx.www_dir, "index.html")  # type: ignore
            if not os.path.isfile(idx_path):
                self._send_bytes(b"<h1>fnos-vod-fast</h1>", "text/html; charset=utf-8")
                return
            with open(idx_path, "rb") as f:
                data = f.read()
            self._send_bytes(data, "text/html; charset=utf-8")

        def _handle_dashboard(self) -> None:
            sources = ctx.store.list_sources()
            settings = ctx.store.get_settings()
            base = (settings.get("public_base_url") or self._base_url()).rstrip("/")
            tok = (settings.get("access_token") or "").strip()
            tok_q = f"?token={tok}" if tok else ""
            top_n = max(1, int(settings.get("top_fast_limit", 15) or 15))
            ok_statuses = ("ready_1080p",) if settings.get("strict_1080p", False) else ("ready_1080p", "ready_720p")
            ready_rank = 0
            bench_cnt = 0
            seen_top_roots = set()
            for s in sources:
                rd = extract_root_domain(s.get("api_url", "")) or s["key"]
                if s["enabled"] and s["status"] in ok_statuses and not s["is_circuit_open"] and rd not in seen_top_roots:
                    seen_top_roots.add(rd)
                    ready_rank += 1
                    if ready_rank <= top_n:
                        s["league_role"] = "top"
                        s["league_rank"] = ready_rank
                    else:
                        s["league_role"] = "bench"
                        s["league_rank"] = ready_rank
                        bench_cnt += 1
                else:
                    s["league_role"] = "bench" if s["status"] in ("pending", "ready_1080p", "ready_720p") else "other"
                    s["league_rank"] = 0
                    if s["status"] in ("pending", "ready_1080p", "ready_720p"):
                        bench_cnt += 1

            ready_1080p = ready_rank
            active_top = min(ready_1080p, top_n)
            circuit_open = sum(1 for s in sources if s["is_circuit_open"])
            ads_total = sum(int(s.get("ads_removed_total") or 0) for s in sources)
            self._send_json(
                {
                    "scanning": ctx.aggregator.is_scanning,
                    "discover_message": ctx.aggregator.discover_message,
                    "stats": {
                        "total_sources": len(sources),
                        "ready_1080p": ready_1080p,
                        "active_top": active_top,
                        "top_limit": top_n,
                        "bench_count": bench_cnt,
                        "circuit_open": circuit_open,
                        "ads_removed_total": ads_total,
                        "cache": WARM_CACHE.stats(),
                        "disk_cache": ctx.lan_accel.disk.stats(),
                    },
                    "urls": {
                        "tvbox_json": f"{base}/api/tvbox.json",
                        "super_cms": f"{base}/api/cms",
                    },
                    "settings": settings,
                    "sources": sources,
                    "logs": ctx.store.recent_logs(40),
                }
            )

        def _handle_proxy_m3u8(self, token: str) -> None:
            resolved = WARM_CACHE.resolve_token(token)
            persisted = None
            if not resolved:
                persisted = ctx.store.get_proxy_token(token)
                if persisted:
                    url = persisted["url"]
                    source_key = persisted.get("source_key", "")
                    WARM_CACHE.register_token(url, source_key=source_key, ttl_sec=3600.0)
                    if persisted.get("backups"):
                        WARM_CACHE.set_backup_urls(token, persisted["backups"])
                    resolved = (url, source_key)
                    ctx.store.add_log("proxy", source_key or "续播兜底", "info", f"Token 已从持久化存储自动恢复（重启/隔天续播）")
            if not resolved:
                ctx.store.add_log("proxy", "播放代理", "failed", f"M3U8 Token 无效或过期: {token[:16]}")
                self._send_json({"error": "invalid or expired token"}, status=403)
                return
            url, source_key = resolved
            settings = ctx.store.get_settings()
            enable_ad = bool(settings.get("enable_ad_filter", True))
            warm_seg = bool(settings.get("enable_warm_first_seg", True))
            timeout = float(settings.get("probe_timeout_sec", 3.5))
            base = (settings.get("public_base_url") or self._base_url()).rstrip("/")

            def _fetch_m3u8(cand_url: str, cand_src: str) -> Optional[Tuple[str, str]]:
                warmed_entry = WARM_CACHE.get_warmed(cand_url, evict_large=False)
                if warmed_entry:
                    txt = warmed_entry.data.decode("utf-8", errors="ignore").lstrip("\ufeff")
                    if "#EXTM3U" in txt and "#EXTINF" in txt:
                        return warmed_entry.final_url or cand_url, txt
                src_o = ctx.store.get_source(cand_src) if cand_src else None
                hdrs = src_o.get("headers") if src_o else None
                fetched = http_fetch_bytes(cand_url, headers=hdrs, max_bytes=512 * 1024, timeout=4.5)
                if not fetched:
                    return None
                m_url, _, raw_b = fetched
                txt = raw_b.decode("utf-8", errors="ignore").lstrip("\ufeff")
                if is_master_playlist(txt):
                    sub_u = select_best_variant(txt, m_url, prefer_1080p=True)
                    if sub_u:
                        sub = http_fetch_bytes(sub_u, headers=hdrs, max_bytes=512 * 1024, timeout=4.5)
                        if sub:
                            m_url, _, raw_b = sub
                            txt = raw_b.decode("utf-8", errors="ignore").lstrip("\ufeff")
                if "#EXTM3U" not in txt or "#EXTINF" not in txt:
                    return None
                return m_url, txt

            got = _fetch_m3u8(url, source_key)
            if not got:
                backups = WARM_CACHE.get_backup_urls(token)
                for b_url, b_src in backups:
                    got = _fetch_m3u8(b_url, b_src)
                    if got:
                        ctx.store.add_log(
                            "proxy",
                            b_src or source_key or "无感切源",
                            "ready_1080p",
                            f"主源 ({source_key or 'primary'}) 拉取失败，已无感无缝切换至备选极速源 ({b_src or 'backup'})",
                        )
                        source_key = b_src or source_key
                        break
            # v2.2.4: Last-resort live cross-source episode revival by persisted title + ep_name!
            if not got:
                if persisted is None:
                    persisted = ctx.store.get_proxy_token(token)
                if persisted and persisted.get("title"):
                    revived_list = ctx.aggregator.revive_episode_url(
                        persisted["title"],
                        persisted.get("ep_name", ""),
                        int(persisted.get("total_eps", 1) or 1),
                        exclude_source=source_key,
                    )
                    for r_url, r_src in revived_list:
                        got = _fetch_m3u8(r_url, r_src)
                        if got:
                            ctx.store.add_log(
                                "proxy",
                                r_src or "动态复活",
                                "ready_1080p",
                                f"原源与备选均失效，已按「{persisted['title']}」({persisted.get('ep_name', '')})动态复活至 {r_src}",
                            )
                            source_key = r_src or source_key
                            break
            if not got:
                ctx.store.add_log("proxy", source_key or "播放代理", "failed", f"上游 M3U8 及备选线路均拉取失败: {url[:100]}")
                self._send_json({"error": "upstream m3u8 failed"}, status=502)
                return
            media_url, raw_text = got

            # LAN Full-Segment Sliding-Window Accelerator (v2.0.0) vs External Lightweight M3U8-Only Proxy
            is_ext = self._is_external_request()
            use_lan_accel = (not is_ext) and bool(settings.get("enable_lan_accelerator", True))
            enable_full_disk = bool(settings.get("enable_full_disk_cache", True))
            use_warm_seg = warm_seg and (not is_ext)

            if use_lan_accel:
                key_index_map: Dict[str, int] = {}

                def _lan_key_rewriter(ku: str) -> str:
                    if ku not in key_index_map:
                        key_index_map[ku] = len(key_index_map)
                    return f"{base}/proxy/k/{token}/{key_index_map[ku]:03d}.key"

                def _lan_seg_rewriter(idx: int, _u: str) -> str:
                    return f"{base}/proxy/s/{token}/{idx:05d}.ts"

                final_res = filter_playlist(
                    raw_text,
                    media_url,
                    source_key=source_key,
                    enable_filter=enable_ad,
                    key_url_rewriter=_lan_key_rewriter,
                    seg_url_rewriter=_lan_seg_rewriter,
                )
                out_text = final_res.text
                ordered_keys = [k for k, _ in sorted(key_index_map.items(), key=lambda kv: kv[1])]
                src_obj = ctx.store.get_source(source_key) if source_key else None
                src_hdrs = src_obj.get("headers") if src_obj else {}
                nxt_info = WARM_CACHE.get_next_episode(token)
                nxt_ep_u = nxt_info[0] if nxt_info else ""
                nxt_ep_tok = nxt_info[2] if nxt_info else ""
                ctx.lan_accel.register_stream(
                    stream_id=token,
                    seg_urls=final_res.seg_urls,
                    key_urls=ordered_keys,
                    source_key=source_key,
                    headers=src_hdrs,
                    enable_full_cache=enable_full_disk,
                    next_ep_url=nxt_ep_u,
                    next_ep_token=nxt_ep_tok,
                )
                if final_res.removed_segments > 0:
                    ctx.store.add_ads_removed(source_key, final_res.removed_segments)
                ctx.store.add_log(
                    "proxy",
                    source_key or "内网加速",
                    "ready_1080p",
                    f"内网全分片加速接管（总 {final_res.total_segments} 片，去广 {final_res.removed_segments}，滑窗+紫盘缓存={'开' if enable_full_disk else '关'}）",
                    ads_removed=final_res.removed_segments,
                )
            else:
                def _key_rewriter(ku: str) -> str:
                    if WARM_CACHE.get_warmed(ku, evict_large=False):
                        kt = WARM_CACHE.register_token(ku, source_key=source_key, ttl_sec=900.0)
                        return f"{base}/proxy/key/{kt}/enc.key"
                    return ku

                final_res = filter_playlist(
                    raw_text,
                    media_url,
                    source_key=source_key,
                    enable_filter=enable_ad,
                    key_url_rewriter=_key_rewriter if use_warm_seg else None,
                )
                out_text = final_res.text
                if final_res.removed_segments > 0:
                    ctx.store.add_ads_removed(source_key, final_res.removed_segments)
                ctx.store.add_log(
                    "proxy",
                    source_key or "外网去广",
                    "ready_1080p",
                    f"外网去广清单下发（总 {final_res.total_segments} 片，去广 {final_res.removed_segments}，分片直连CDN）",
                    ads_removed=final_res.removed_segments,
                )

            # Silent background pre-warm of Next Episode (episode N+1) for instant binge-watching!
            nxt = WARM_CACHE.get_next_episode(token)
            if nxt:
                nxt_url, nxt_src, _nxt_tok = nxt
                if not WARM_CACHE.get_warmed(nxt_url, evict_large=False):
                    nxt_mode = "warm" if use_warm_seg else "light"
                    threading.Thread(
                        target=probe_url,
                        kwargs={
                            "url": nxt_url,
                            "source_key": nxt_src,
                            "mode": nxt_mode,
                            "enable_ad_filter": enable_ad,
                            "min_vod_duration_sec": int(settings.get("min_vod_duration_sec", 90)),
                            "timeout": max(timeout, 4.0),
                        },
                        daemon=True,
                    ).start()

            self._send_bytes(out_text.encode("utf-8"), "application/vnd.apple.mpegurl; charset=utf-8")

        def _handle_lan_key(self, token: str, key_idx: int) -> None:
            data = ctx.lan_accel.fetch_or_get_key(token, key_idx)
            if not data:
                self._send_json({"error": "key unavailable"}, status=502)
                return
            self._send_bytes(data, "application/octet-stream")

        def _handle_lan_seg(self, token: str, idx: int) -> None:
            enable_full = bool(ctx.store.get_settings().get("enable_full_disk_cache", True))
            kind, payload = ctx.lan_accel.open_for_player(token, idx, enable_full_cache=enable_full)
            if kind == "none":
                self._send_json({"error": "segment not found"}, status=404)
                return
            try:
                if kind == "bytes":
                    ct, data = payload  # type: ignore
                    self._send_bytes_with_range(data, ct)
                    return
                if kind == "file":
                    self._send_file_with_range(str(payload), "video/mp2t")
                    return
                if kind == "stream":
                    shared = payload  # type: ignore
                    self.send_response(200)
                    self.send_header("Content-Type", shared.content_type or "video/mp2t")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    for chunk in shared.iter_chunks():
                        self.wfile.write(f"{len(chunk):x}\r\n".encode("ascii"))
                        self.wfile.write(chunk)
                        self.wfile.write(b"\r\n")
                        self.wfile.flush()
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                # Player closed connection early (seek/switch episode) - safely ignore!
                pass

        def _parse_range_header(self, total_len: int) -> Optional[Tuple[int, int]]:
            rng = (self.headers.get("Range") or "").strip()
            if not rng.lower().startswith("bytes="):
                return None
            spec = rng[6:].split(",", 1)[0].strip()
            if "-" not in spec:
                return None
            s_part, e_part = spec.split("-", 1)
            try:
                if s_part == "":
                    suffix = int(e_part)
                    start = max(0, total_len - suffix)
                    end = total_len - 1
                else:
                    start = int(s_part)
                    end = int(e_part) if e_part else (total_len - 1)
                if start < 0 or start >= total_len:
                    return None
                end = min(end, total_len - 1)
                if end < start:
                    return None
                return start, end
            except Exception:
                return None

        def _send_bytes_with_range(self, data: bytes, content_type: str) -> None:
            total = len(data)
            r = self._parse_range_header(total)
            if r is not None:
                start, end = r
                part = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Type", content_type)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                self.send_header("Content-Length", str(len(part)))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(part)
            else:
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", str(total))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(data)

        def _send_file_with_range(self, path: str, content_type: str) -> None:
            total = os.path.getsize(path)
            r = self._parse_range_header(total)
            if r is not None:
                start, end = r
                length = end - start + 1
                self.send_response(206)
                self.send_header("Content-Type", content_type)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                self.send_header("Content-Length", str(length))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                with open(path, "rb") as f:
                    f.seek(start)
                    rem = length
                    while rem > 0:
                        chunk = f.read(min(65536, rem))
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                        rem -= len(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", str(total))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                with open(path, "rb") as f:
                    while True:
                        chunk = f.read(65536)
                        if not chunk:
                            break
                        self.wfile.write(chunk)

        def _handle_proxy_key(self, token: str) -> None:
            resolved = WARM_CACHE.resolve_token(token)
            if not resolved:
                self._send_json({"error": "invalid token"}, status=403)
                return
            url, _ = resolved
            warmed = WARM_CACHE.get_warmed(url, evict_large=False)
            if warmed:
                self._send_bytes(warmed.data, "application/octet-stream")
                return
            fetched = http_fetch_bytes(url, max_bytes=1024, timeout=4.0)
            if not fetched:
                self._send_json({"error": "key fetch failed"}, status=502)
                return
            self._send_bytes(fetched[2], "application/octet-stream")

        def _handle_proxy_seg(self, token: str) -> None:
            resolved = WARM_CACHE.resolve_token(token)
            if not resolved:
                self._send_json({"error": "invalid token"}, status=403)
                return
            url, _ = resolved

            # 1. Completed in RAM
            warmed = WARM_CACHE.get_warmed(url, evict_large=True)
            if warmed:
                self._send_bytes(warmed.data, warmed.content_type or "video/mp2t")
                return

            # 2. Active SharedSegmentStream (streaming out of RAM while probe thread finishes downloading!)
            shared = WARM_CACHE.get_shared(url)
            if shared:
                self.send_response(200)
                self.send_header("Content-Type", shared.content_type or "video/mp2t")
                self.send_header("Transfer-Encoding", "chunked")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                try:
                    for chunk in shared.iter_chunks():
                        self.wfile.write(f"{len(chunk):x}\r\n".encode("ascii"))
                        self.wfile.write(chunk)
                        self.wfile.write(b"\r\n")
                        self.wfile.flush()
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
                except Exception:
                    pass
                return

            # 3. Fallback: redirect player directly to upstream CDN
            self.send_response(302)
            self.send_header("Location", url)
            self.send_header("Content-Length", "0")
            self.end_headers()

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="fnos-vod-fast server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("WEB_PORT", "18690")))
    parser.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "./data"))
    parser.add_argument("--www-dir", default=os.environ.get("WWW_DIR", "../www"))
    args = parser.parse_args()

    ctx = AppContext(args.data_dir, args.www_dir)
    httpd = ThreadingHTTPServer((args.host, args.port), make_handler(ctx))
    httpd.ctx = ctx  # type: ignore

    def _shutdown(signum, frame):
        ctx.aggregator.stop_scheduler()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(f"fnos-vod-fast listening on http://{args.host}:{args.port} (data={args.data_dir})", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
