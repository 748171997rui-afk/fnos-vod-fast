#!/usr/bin/env python3
"""
NAS LAN Stream Accelerator (v2.0.0):
1. KeepAlivePool: thread-safe HTTP/HTTPS persistent connection pool (avoids repeated TCP/TLS handshakes)
   with redirect handling and automatic 2x retry on stale sockets.
2. DiskLRUCache: atomic (.tmp -> os.replace) per-stream directory cache on /vol2 HDD with configurable
   GB cap (default 10GB), automatic LRU eviction of oldest streams, and persistent AES-128 key caching.
3. LanStreamAccelerator:
   - P0 (Highest): active player segment request (RAM -> Disk Range-206 -> in-flight SharedSegmentStream -> live stream-through + atomic disk write)
   - P1 (High): 3-thread sliding-window prefetch of next 6-8 segments ahead of current playback index
   - P2 (Low): background full-episode + next-episode sequential caching, automatically yielding whenever P0 is active
   - 60-second idle auto-brake: stops background P2 caching if player goes silent for >60s.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import hashlib
import http.client
import json
import os
import queue
import shutil
import ssl
import threading
import time
from typing import Dict, Iterator, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

from warm_cache import SharedSegmentStream, WARM_CACHE


DEFAULT_UA = "Mozilla/5.0 (Linux; Android 11; TV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE


# ---------------------------------------------------------------------------
# 1. Thread-safe HTTP Keep-Alive Connection Pool
# ---------------------------------------------------------------------------

class KeepAlivePool:
    """Lightweight stdlib HTTP/HTTPS Keep-Alive connection pool."""

    def __init__(self, max_per_host: int = 3, idle_ttl: float = 30.0):
        self.max_per_host = max_per_host
        self.idle_ttl = idle_ttl
        self._lock = threading.Lock()
        self._pools: Dict[Tuple[str, str, int], List[Tuple[float, http.client.HTTPConnection]]] = {}
        self._host_sems: Dict[str, threading.Semaphore] = {}

    def _host_sem(self, host: str) -> threading.Semaphore:
        with self._lock:
            sem = self._host_sems.get(host)
            if sem is None:
                sem = threading.Semaphore(self.max_per_host)
                self._host_sems[host] = sem
            return sem

    def _acquire(self, scheme: str, host: str, port: int, timeout: float) -> http.client.HTTPConnection:
        key = (scheme, host, port)
        now = time.time()
        with self._lock:
            lst = self._pools.get(key)
            while lst:
                ts, conn = lst.pop()
                if now - ts <= self.idle_ttl and conn.sock is not None:
                    try:
                        conn.sock.settimeout(timeout)
                        return conn
                    except Exception:
                        try:
                            conn.close()
                        except Exception:
                            pass
                else:
                    try:
                        conn.close()
                    except Exception:
                        pass
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=_SSL_CTX)
        return http.client.HTTPConnection(host, port, timeout=timeout)

    def _release(self, scheme: str, host: str, port: int, conn: http.client.HTTPConnection) -> None:
        key = (scheme, host, port)
        with self._lock:
            lst = self._pools.setdefault(key, [])
            if len(lst) < self.max_per_host:
                lst.append((time.time(), conn))
                return
        try:
            conn.close()
        except Exception:
            pass

    def open_stream(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 6.0,
        max_redirects: int = 4,
    ) -> Optional[Tuple[int, str, int, Iterator[bytes]]]:
        """
        Open a GET request using pooled Keep-Alive connections with automatic 2x retry.
        Returns (status_code, content_type, content_length, chunk_iterator) or None.
        """
        cur_url = url
        for _redir in range(max_redirects + 1):
            parsed = urlparse(cur_url)
            scheme = (parsed.scheme or "http").lower()
            host = parsed.hostname or ""
            if not host:
                return None
            port = parsed.port or (443 if scheme == "https" else 80)
            path = parsed.path or "/"
            if parsed.query:
                path = f"{path}?{parsed.query}"

            req_hdrs = {
                "User-Agent": DEFAULT_UA,
                "Accept": "*/*",
                "Connection": "keep-alive",
            }
            if headers:
                req_hdrs.update(headers)

            sem = self._host_sem(host)
            sem.acquire()
            resp = None
            conn = None
            for attempt in range(2):
                conn = self._acquire(scheme, host, port, timeout)
                try:
                    conn.request("GET", path, headers=req_hdrs)
                    resp = conn.getresponse()
                    break
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = None
                    resp = None
                    if attempt == 1:
                        sem.release()
                        return None

            if resp is None or conn is None:
                sem.release()
                return None

            status = resp.status
            if status in (301, 302, 303, 307, 308):
                loc = resp.getheader("Location")
                try:
                    resp.read()
                    self._release(scheme, host, port, conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
                sem.release()
                if not loc:
                    return None
                cur_url = urljoin(cur_url, loc)
                continue

            if status < 200 or status >= 300:
                try:
                    resp.read()
                    conn.close()
                except Exception:
                    pass
                sem.release()
                return None

            ct = resp.getheader("Content-Type") or "video/mp2t"
            try:
                clen = int(resp.getheader("Content-Length") or "-1")
            except Exception:
                clen = -1
            conn_hdr = (resp.getheader("Connection") or "").lower()
            te_hdr = (resp.getheader("Transfer-Encoding") or "").lower()
            # HTTP/1.1 Keep-Alive is ONLY safe when framing length is explicit (Content-Length or chunked)
            can_keep = (conn_hdr != "close") and (clen >= 0 or "chunked" in te_hdr)

            def _iter_body(c=conn, r=resp, sc=scheme, h=host, p=port, ka=can_keep, s_lock=sem):
                finished = False
                deadline = time.time() + 10.0
                try:
                    while True:
                        if time.time() > deadline:
                            raise TimeoutError("segment total read deadline exceeded")
                        chunk = r.read(32768)
                        if not chunk:
                            finished = True
                            break
                        yield chunk
                finally:
                    if finished and ka:
                        self._release(sc, h, p, c)
                    else:
                        try:
                            c.close()
                        except Exception:
                            pass
                    s_lock.release()

            return status, ct, clen, _iter_body()
        return None


# ---------------------------------------------------------------------------
# 2. Atomic Per-Stream Disk LRU Cache (for /vol2 purple HDD)
# ---------------------------------------------------------------------------

class DiskLRUCache:
    """Stores cached .ts segments & AES keys under <data_dir>/cache/<stream_id>/ with atomic writes and GB LRU eviction."""

    def __init__(self, cache_root: str, max_bytes: int = 10 * 1024 * 1024 * 1024):
        self.root = cache_root
        self.max_bytes = max(256 * 1024 * 1024, max_bytes)
        self._lock = threading.Lock()
        self.hit_count = 0
        self.miss_count = 0
        os.makedirs(self.root, exist_ok=True)
        self._cleanup_orphan_tmps()

    def set_max_gb(self, gb: float) -> None:
        self.max_bytes = max(256 * 1024 * 1024, int(max(0.5, gb) * 1024 * 1024 * 1024))
        self.evict_if_needed()

    def _cleanup_orphan_tmps(self) -> None:
        try:
            for dirpath, _dirs, files in os.walk(self.root):
                for fn in files:
                    if ".tmp." in fn:
                        try:
                            os.remove(os.path.join(dirpath, fn))
                        except Exception:
                            pass
        except Exception:
            pass

    def _stream_dir(self, stream_id: str) -> str:
        safe = "".join(c for c in stream_id if c.isalnum() or c in ("_", "-"))[:32] or "default"
        return os.path.join(self.root, safe)

    def seg_path(self, stream_id: str, idx: int) -> str:
        return os.path.join(self._stream_dir(stream_id), f"{idx:05d}.ts")

    def key_path(self, stream_id: str, key_idx: int) -> str:
        return os.path.join(self._stream_dir(stream_id), f"key_{key_idx:03d}.key")

    def has_seg(self, stream_id: str, idx: int) -> bool:
        p = self.seg_path(stream_id, idx)
        try:
            return os.path.isfile(p) and os.path.getsize(p) > 0
        except Exception:
            return False

    def get_seg_path(self, stream_id: str, idx: int) -> Optional[str]:
        p = self.seg_path(stream_id, idx)
        if os.path.isfile(p) and os.path.getsize(p) > 0:
            self._touch_stream(stream_id)
            with self._lock:
                self.hit_count += 1
            return p
        return None

    def put_bytes_atomic(self, final_path: str, stream_id: str, data: bytes) -> bool:
        if not data:
            return False
        sdir = self._stream_dir(stream_id)
        os.makedirs(sdir, exist_ok=True)
        tmp = f"{final_path}.tmp.{threading.get_ident()}"
        try:
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, final_path)
            self._touch_stream(stream_id)
            return True
        except Exception:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass
            return False

    def _touch_stream(self, stream_id: str) -> None:
        sdir = self._stream_dir(stream_id)
        try:
            os.makedirs(sdir, exist_ok=True)
            marker = os.path.join(sdir, ".touch")
            with open(marker, "wb") as f:
                f.write(str(int(time.time())).encode("ascii"))
        except Exception:
            pass

    def _dir_size_and_mtime(self, sdir: str) -> Tuple[int, float, int]:
        total = 0
        segs = 0
        mtime = 0.0
        try:
            touch_p = os.path.join(sdir, ".touch")
            if os.path.isfile(touch_p):
                mtime = os.path.getmtime(touch_p)
            for fn in os.listdir(sdir):
                fp = os.path.join(sdir, fn)
                if os.path.isfile(fp) and not ".tmp." in fn:
                    sz = os.path.getsize(fp)
                    total += sz
                    if fn.endswith(".ts"):
                        segs += 1
                    mt = os.path.getmtime(fp)
                    if mt > mtime:
                        mtime = mt
        except Exception:
            pass
        return total, mtime, segs

    def evict_if_needed(self, active_stream_id: str = "") -> None:
        with self._lock:
            entries = []
            total_all = 0
            try:
                for name in os.listdir(self.root):
                    sdir = os.path.join(self.root, name)
                    if not os.path.isdir(sdir):
                        continue
                    sz, mt, _ = self._dir_size_and_mtime(sdir)
                    total_all += sz
                    entries.append((mt, sz, name, sdir))
            except Exception:
                return

            if total_all <= self.max_bytes:
                return

            entries.sort(key=lambda x: x[0])  # oldest first
            for _mt, sz, name, sdir in entries:
                if total_all <= int(self.max_bytes * 0.85):
                    break
                if active_stream_id and name == active_stream_id:
                    continue
                try:
                    shutil.rmtree(sdir, ignore_errors=True)
                    total_all -= sz
                except Exception:
                    pass

    def stats(self) -> Dict[str, int]:
        total_bytes = 0
        stream_cnt = 0
        seg_cnt = 0
        try:
            for name in os.listdir(self.root):
                sdir = os.path.join(self.root, name)
                if os.path.isdir(sdir):
                    sz, _mt, segs = self._dir_size_and_mtime(sdir)
                    if segs > 0:
                        stream_cnt += 1
                        seg_cnt += segs
                        total_bytes += sz
        except Exception:
            pass
        with self._lock:
            hits = self.hit_count
            misses = self.miss_count
        total_req = hits + misses
        hit_pct = int(round((hits * 100.0) / total_req)) if total_req > 0 else 0
        return {
            "used_bytes": total_bytes,
            "max_bytes": self.max_bytes,
            "cached_streams": stream_cnt,
            "cached_segments": seg_cnt,
            "hits": hits,
            "misses": misses,
            "hit_rate_pct": hit_pct,
        }

    def clear_all(self) -> int:
        removed = 0
        with self._lock:
            try:
                for name in os.listdir(self.root):
                    sdir = os.path.join(self.root, name)
                    if os.path.isdir(sdir):
                        shutil.rmtree(sdir, ignore_errors=True)
                        removed += 1
            except Exception:
                pass
            self.hit_count = 0
            self.miss_count = 0
        return removed


# ---------------------------------------------------------------------------
# 3. LAN Stream Accelerator (P0/P1/P2 + 60s Idle Auto-Brake)
# ---------------------------------------------------------------------------

@dataclass
class StreamSession:
    stream_id: str
    source_key: str
    seg_urls: List[str]
    key_urls: List[str] = field(default_factory=list)
    headers: Dict[str, str] = field(default_factory=dict)
    current_idx: int = 0
    last_client_ts: float = field(default_factory=time.time)
    p2_cursor: int = 0
    next_ep_url: str = ""
    next_ep_token: str = ""
    next_ep_triggered: bool = False


class LanStreamAccelerator:
    """Coordinates P0 active playback, P1 3-thread sliding window, and P2 background full-movie/next-ep caching."""

    IDLE_BRAKE_SEC = 60.0
    P1_WINDOW_SIZE = 6  # Prefetch next 6 segments ahead

    def __init__(self, data_dir: str, max_disk_gb: float = 10.0):
        self.pool = KeepAlivePool(max_per_host=3, idle_ttl=30.0)
        self.disk = DiskLRUCache(os.path.join(data_dir, "cache"), max_bytes=int(max_disk_gb * 1024 * 1024 * 1024))
        self._lock = threading.Lock()
        self._sessions: Dict[str, StreamSession] = {}
        self._inflight: Dict[Tuple[str, int], SharedSegmentStream] = {}
        self._p0_active = 0
        self._active_stream_id = ""
        self._p1_exec = ThreadPoolExecutor(max_workers=2, thread_name_prefix="lan-p1")
        self._p2_exec = ThreadPoolExecutor(max_workers=1, thread_name_prefix="lan-p2")
        self._p2_queued: set = set()
        self._next_ep_resolver = None

    def set_next_ep_resolver(self, fn) -> None:
        self._next_ep_resolver = fn

    def register_stream(
        self,
        stream_id: str,
        seg_urls: List[str],
        key_urls: Optional[List[str]] = None,
        source_key: str = "",
        headers: Optional[Dict[str, str]] = None,
        enable_full_cache: bool = True,
        next_ep_url: str = "",
        next_ep_token: str = "",
    ) -> StreamSession:
        now = time.time()
        with self._lock:
            sess = self._sessions.get(stream_id)
            if sess is None or len(sess.seg_urls) != len(seg_urls):
                sess = StreamSession(
                    stream_id=stream_id,
                    source_key=source_key,
                    seg_urls=list(seg_urls),
                    key_urls=list(key_urls or []),
                    headers=dict(headers or {}),
                    current_idx=0,
                    last_client_ts=now,
                    p2_cursor=0,
                    next_ep_url=next_ep_url,
                    next_ep_token=next_ep_token,
                )
                self._sessions[stream_id] = sess
                if len(self._sessions) > 64:
                    oldest = min(self._sessions.values(), key=lambda s: s.last_client_ts)
                    self._sessions.pop(oldest.stream_id, None)
            else:
                sess.last_client_ts = now
                if next_ep_url:
                    sess.next_ep_url = next_ep_url
                if next_ep_token:
                    sess.next_ep_token = next_ep_token
            self._active_stream_id = stream_id

        # Kick off P1 prefetch for segments 0..5 immediately
        self._schedule_p1(sess, 0)
        if enable_full_cache:
            self._schedule_p2(sess)
        return sess

    def get_session(self, stream_id: str) -> Optional[StreamSession]:
        with self._lock:
            return self._sessions.get(stream_id)

    def fetch_or_get_key(self, stream_id: str, key_idx: int) -> Optional[bytes]:
        kp = self.disk.key_path(stream_id, key_idx)
        if os.path.isfile(kp) and os.path.getsize(kp) > 0:
            try:
                with open(kp, "rb") as f:
                    return f.read()
            except Exception:
                pass
        sess = self.get_session(stream_id)
        if not sess or key_idx < 0 or key_idx >= len(sess.key_urls):
            return None
        ku = sess.key_urls[key_idx]
        warmed = WARM_CACHE.get_warmed(ku, evict_large=False)
        if warmed:
            self.disk.put_bytes_atomic(kp, stream_id, warmed.data)
            return warmed.data
        res = self.pool.open_stream(ku, headers=sess.headers, timeout=5.0)
        if not res:
            return None
        data = b"".join(res[3])
        if data:
            WARM_CACHE.put_warmed(ku, "application/octet-stream", data, keep_on_read=True)
            self.disk.put_bytes_atomic(kp, stream_id, data)
            return data
        return None

    def _schedule_p1(self, sess: StreamSession, start_idx: int) -> None:
        end_idx = min(len(sess.seg_urls), start_idx + self.P1_WINDOW_SIZE)
        for idx in range(start_idx, end_idx):
            if self.disk.has_seg(sess.stream_id, idx):
                continue
            with self._lock:
                if (sess.stream_id, idx) in self._inflight:
                    continue
            self._p1_exec.submit(self._prefetch_one, sess, idx, False)

    def _schedule_p2(self, sess: StreamSession) -> None:
        with self._lock:
            if sess.stream_id in self._p2_queued:
                return
            self._p2_queued.add(sess.stream_id)
        self._p2_exec.submit(self._p2_full_worker, sess)

    def _p2_full_worker(self, sess: StreamSession) -> None:
        """Low-priority sequential full-movie cacher with 60s idle auto-brake and P0 yield."""
        try:
            n = len(sess.seg_urls)
            idx = max(0, sess.current_idx)
            evict_counter = 0
            while idx < n:
                # 60s idle auto-brake: stop downloading if TV stopped playing this movie!
                if time.time() - sess.last_client_ts > self.IDLE_BRAKE_SEC:
                    break
                # Pause briefly if another movie became active
                if self._active_stream_id and self._active_stream_id != sess.stream_id:
                    break
                # Yield bandwidth whenever P0 player request is in flight!
                while self._p0_active > 0:
                    time.sleep(0.1)
                    if time.time() - sess.last_client_ts > self.IDLE_BRAKE_SEC:
                        return
                # Follow user seek forward if they jumped ahead
                if sess.current_idx > idx:
                    idx = sess.current_idx
                if not self.disk.has_seg(sess.stream_id, idx):
                    self._prefetch_one(sess, idx, True)
                    evict_counter += 1
                    if evict_counter % 20 == 0:
                        self.disk.evict_if_needed(active_stream_id=sess.stream_id)
                idx += 1
                sess.p2_cursor = idx
            self.disk.evict_if_needed(active_stream_id=sess.stream_id)

            # Once Episode N is fully cached onto /vol2 and user is still watching, silently cache Episode N+1!
            if (
                sess.next_ep_url
                and sess.next_ep_token
                and not sess.next_ep_triggered
                and self._next_ep_resolver is not None
                and (time.time() - sess.last_client_ts <= self.IDLE_BRAKE_SEC)
                and self._active_stream_id == sess.stream_id
            ):
                sess.next_ep_triggered = True
                resolved = self._next_ep_resolver(sess.next_ep_url, sess.source_key)
                if resolved:
                    nxt_segs, nxt_keys = resolved
                    nxt_sess = StreamSession(
                        stream_id=sess.next_ep_token,
                        source_key=sess.source_key,
                        seg_urls=nxt_segs,
                        key_urls=nxt_keys,
                        headers=dict(sess.headers),
                        last_client_ts=sess.last_client_ts,
                    )
                    with self._lock:
                        self._sessions.setdefault(nxt_sess.stream_id, nxt_sess)
                    for n_idx in range(len(nxt_segs)):
                        if time.time() - sess.last_client_ts > self.IDLE_BRAKE_SEC:
                            break
                        if self._active_stream_id != sess.stream_id:
                            break
                        while self._p0_active > 0:
                            time.sleep(0.15)
                        if not self.disk.has_seg(nxt_sess.stream_id, n_idx):
                            self._prefetch_one(nxt_sess, n_idx, True)
                            if n_idx % 20 == 0:
                                self.disk.evict_if_needed(active_stream_id=sess.stream_id)
                    self.disk.evict_if_needed(active_stream_id=sess.stream_id)
        finally:
            with self._lock:
                self._p2_queued.discard(sess.stream_id)

    def cache_full_stream_idle(
        self,
        stream_id: str,
        seg_urls: List[str],
        key_urls: List[str],
        source_key: str,
        headers: Optional[Dict[str, str]] = None,
        stop_event: Optional[threading.Event] = None,
        max_segments: int = 1200,
    ) -> Tuple[int, int]:
        """Idle-time (e.g. 03:00 AM) sequential full-movie pre-download into /vol2 disk LRU cache.
        Yields immediately whenever an active player (P0) is streaming.
        Returns (downloaded_now, total_target_segments).
        """
        if not stream_id or not seg_urls:
            return 0, 0
        target_n = min(len(seg_urls), max(1, int(max_segments)))
        sess = StreamSession(
            stream_id=stream_id,
            source_key=source_key,
            seg_urls=list(seg_urls),
            key_urls=list(key_urls),
            headers=dict(headers or {}),
            last_client_ts=time.time(),
        )
        with self._lock:
            self._sessions.setdefault(stream_id, sess)

        # Pre-fetch AES-128 keys onto disk first
        for k_idx in range(len(key_urls)):
            if stop_event and stop_event.is_set():
                return 0, target_n
            self.fetch_or_get_key(stream_id, k_idx)

        downloaded = 0
        evict_counter = 0
        for idx in range(target_n):
            if stop_event and stop_event.is_set():
                break
            while self._p0_active > 0:
                if stop_event and stop_event.is_set():
                    break
                time.sleep(0.2)
            if self.disk.has_seg(stream_id, idx):
                continue
            ok = self._prefetch_one(sess, idx, True)
            if ok:
                downloaded += 1
                evict_counter += 1
                if evict_counter % 20 == 0:
                    self.disk.evict_if_needed(active_stream_id=stream_id)
        self.disk.evict_if_needed(active_stream_id=stream_id)
        return downloaded, target_n

    def _prefetch_one(self, sess: StreamSession, idx: int, is_p2: bool) -> bool:
        if idx < 0 or idx >= len(sess.seg_urls):
            return False
        if self.disk.has_seg(sess.stream_id, idx):
            return True
        seg_url = sess.seg_urls[idx]

        # If already in RAM WarmMediaCache (from initial probe), flush directly to disk!
        warmed = WARM_CACHE.get_warmed(seg_url, evict_large=False)
        if warmed:
            self.disk.put_bytes_atomic(self.disk.seg_path(sess.stream_id, idx), sess.stream_id, warmed.data)
            return True

        key = (sess.stream_id, idx)
        with self._lock:
            if key in self._inflight:
                return True
            shared = SharedSegmentStream(seg_url, content_type="video/mp2t")
            self._inflight[key] = shared

        buf = bytearray()
        ok = False
        try:
            res = self.pool.open_stream(seg_url, headers=sess.headers, timeout=6.0)
            if not res:
                shared.fail()
                return False
            _, ct, clen, it = res
            shared.content_type = ct
            for chunk in it:
                # If P2 and player jumped away or went idle, abort gracefully
                if is_p2 and (time.time() - sess.last_client_ts > self.IDLE_BRAKE_SEC):
                    shared.fail()
                    return False
                buf.extend(chunk)
                shared.write(chunk)
            shared.end()
            if buf:
                data = bytes(buf)
                self.disk.put_bytes_atomic(self.disk.seg_path(sess.stream_id, idx), sess.stream_id, data)
                # Keep near-window segments in RAM too for 10ms LAN hit
                if abs(idx - sess.current_idx) <= self.P1_WINDOW_SIZE:
                    WARM_CACHE.put_warmed(seg_url, ct, data, keep_on_read=False)
                ok = True
            return ok
        except Exception:
            shared.fail()
            return False
        finally:
            with self._lock:
                if self._inflight.get(key) is shared:
                    self._inflight.pop(key, None)

    def open_for_player(
        self,
        stream_id: str,
        idx: int,
        enable_full_cache: bool = True,
    ) -> Tuple[str, object]:
        """
        P0 entry point for serving a segment to the TV player.
        Returns one of:
          ("file", file_path)             -> Disk hit (supports HTTP 206 Range!)
          ("bytes", (content_type, data)) -> RAM hit
          ("stream", SharedSegmentStream) -> Live streaming handoff (zero wait!)
          ("none", None)                  -> Not found / failed
        """
        sess = self.get_session(stream_id)
        if not sess or idx < 0 or idx >= len(sess.seg_urls):
            return "none", None

        sess.last_client_ts = time.time()
        sess.current_idx = idx
        self._active_stream_id = stream_id

        # Always schedule P1 sliding window ahead & ensure P2 is running
        self._schedule_p1(sess, idx + 1)
        if enable_full_cache:
            self._schedule_p2(sess)

        seg_url = sess.seg_urls[idx]

        # 1. Check RAM hot cache first
        warmed = WARM_CACHE.get_warmed(seg_url, evict_large=False)
        if warmed:
            with self.disk._lock:
                self.disk.hit_count += 1
            return "bytes", (warmed.content_type or "video/mp2t", warmed.data)

        # 2. Check /vol2 Disk LRU cache (supports Range 206!)
        disk_p = self.disk.get_seg_path(stream_id, idx)
        if disk_p:
            return "file", disk_p

        # 3. Check in-flight SharedSegmentStream (already being downloaded by P1/P2!)
        key = (stream_id, idx)
        with self._lock:
            existing = self._inflight.get(key)
        if existing is not None:
            with self.disk._lock:
                self.disk.hit_count += 1
            return "stream", existing

        # 4. Cache miss (e.g., user sought far ahead): start P0 high-priority live stream-through + atomic disk write!
        with self.disk._lock:
            self.disk.miss_count += 1

        shared = SharedSegmentStream(seg_url, content_type="video/mp2t")
        with self._lock:
            self._inflight[key] = shared
            self._p0_active += 1

        def _p0_fetch():
            buf = bytearray()
            try:
                res = self.pool.open_stream(seg_url, headers=sess.headers, timeout=7.0)
                if not res:
                    shared.fail()
                    return
                _, ct, _clen, it = res
                shared.content_type = ct
                for chunk in it:
                    buf.extend(chunk)
                    shared.write(chunk)
                shared.end()
                if buf:
                    data = bytes(buf)
                    self.disk.put_bytes_atomic(self.disk.seg_path(stream_id, idx), stream_id, data)
            except Exception:
                shared.fail()
            finally:
                with self._lock:
                    if self._inflight.get(key) is shared:
                        self._inflight.pop(key, None)
                    self._p0_active = max(0, self._p0_active - 1)

        threading.Thread(target=_p0_fetch, daemon=True, name=f"lan-p0-{idx}").start()
        return "stream", shared
