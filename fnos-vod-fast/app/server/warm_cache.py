#!/usr/bin/env python3
"""
In-memory Warm Media Cache & Single-Producer Multi-Consumer SharedSegmentStream.
Ported from Summer-Tv WarmMediaCache.java + SharedSegmentStream.java.

Allows StreamProbe to start downloading the first .ts segment while checking real SPS
resolution, and immediately hand off that in-progress (or completed) segment to the
player over LAN via /proxy/seg without re-fetching from the upstream CDN.
"""

from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import threading
import time
from typing import Dict, Iterator, List, Optional, Tuple


DEFAULT_MAX_BYTES = 64 * 1024 * 1024  # 64 MB on NAS RAM
DEFAULT_TTL_SEC = 900.0               # 15 minutes TTL on NAS
IDLE_STREAM_LIMIT = 8 * 1024 * 1024
ACTIVE_STREAM_LIMIT = 48 * 1024 * 1024


class SharedSegmentStream:
    """Single-producer, multi-consumer in-memory chunked stream."""

    def __init__(self, url: str, content_type: str = "video/mp2t", content_length: int = -1):
        self.url = url
        self.content_type = content_type or "video/mp2t"
        self.content_length = content_length
        self.created_at = time.time()

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._chunks: List[bytes] = []
        self._total_written = 0
        self._completed = False
        self._failed = False
        self._active_readers = 0

    def write(self, data: bytes) -> bool:
        if not data:
            return True
        with self._cond:
            if self._completed or self._failed:
                return False
            limit = ACTIVE_STREAM_LIMIT if self._active_readers > 0 else IDLE_STREAM_LIMIT
            if self._total_written + len(data) > limit:
                self._failed = True
                self._cond.notify_all()
                return False
            self._chunks.append(data)
            self._total_written += len(data)
            self._cond.notify_all()
            return True

    def end(self) -> Optional[bytes]:
        with self._cond:
            if self._completed or self._failed:
                return None
            self._completed = True
            self._cond.notify_all()
            if self._total_written <= IDLE_STREAM_LIMIT:
                return b"".join(self._chunks)
            return None

    def fail(self) -> None:
        with self._cond:
            if not self._completed:
                self._failed = True
                self._cond.notify_all()

    def iter_chunks(self) -> Iterator[bytes]:
        with self._cond:
            if self._failed and not self._completed:
                return
            self._active_readers += 1
        idx = 0
        try:
            while True:
                with self._cond:
                    while idx >= len(self._chunks):
                        if self._completed:
                            return
                        if self._failed:
                            return
                        self._cond.wait(timeout=5.0)
                    chunk = self._chunks[idx]
                    idx += 1
                yield chunk
        finally:
            with self._cond:
                self._active_readers = max(0, self._active_readers - 1)


@dataclass
class WarmEntry:
    url: str
    content_type: str
    data: bytes
    keep_on_read: bool
    expire_at: float
    final_url: str = ""


class WarmMediaCache:
    """Bounded LRU cache for warmed M3U8 manifests, AES-128 keys, first segments, and safe proxy tokens."""

    def __init__(self, max_bytes: int = DEFAULT_MAX_BYTES, ttl_sec: float = DEFAULT_TTL_SEC):
        self.max_bytes = max_bytes
        self.ttl_sec = ttl_sec
        self._lock = threading.Lock()
        self._warmed: "OrderedDict[str, WarmEntry]" = OrderedDict()
        self._cur_bytes = 0
        self._active_flows: Dict[str, SharedSegmentStream] = {}
        # Token registry prevents open-proxy SSRF: only URLs registered by our aggregator/filter can be proxied
        self._tokens: "OrderedDict[str, Tuple[str, str, float]]" = OrderedDict()  # token -> (url, source_key, expire_at)
        self._next_ep: "OrderedDict[str, Tuple[str, str, str]]" = OrderedDict()  # token -> (next_ep_url, source_key, next_token)
        self._backups: "OrderedDict[str, List[Tuple[str, str]]]" = OrderedDict()  # token -> [(backup_url, source_key), ...]

    def set_backup_urls(self, token: str, backups: List[Tuple[str, str]]) -> None:
        if not token or not backups:
            return
        dedup: List[Tuple[str, str]] = []
        seen = set()
        for bu, bsrc in backups:
            if bu and bu not in seen:
                seen.add(bu)
                dedup.append((bu, bsrc or ""))
            if len(dedup) >= 3:
                break
        if not dedup:
            return
        with self._lock:
            self._backups[token] = dedup
            self._backups.move_to_end(token)
            while len(self._backups) > 2048:
                self._backups.popitem(last=False)

    def get_backup_urls(self, token: str) -> List[Tuple[str, str]]:
        with self._lock:
            return list(self._backups.get(token) or [])

    def set_next_episode(self, token: str, next_url: str, source_key: str = "", next_token: str = "") -> None:
        if not token or not next_url:
            return
        with self._lock:
            self._next_ep[token] = (next_url, source_key, next_token)
            self._next_ep.move_to_end(token)
            while len(self._next_ep) > 2048:
                self._next_ep.popitem(last=False)

    def get_next_episode(self, token: str) -> Optional[Tuple[str, str, str]]:
        with self._lock:
            return self._next_ep.get(token)

    def register_token(self, url: str, source_key: str = "", ttl_sec: float = 3600.0) -> str:
        token = hashlib.sha256(f"{source_key}|{url}".encode("utf-8")).hexdigest()[:24]
        now = time.time()
        with self._lock:
            self._tokens[token] = (url, source_key, now + ttl_sec)
            self._tokens.move_to_end(token)
            while len(self._tokens) > 4096:
                self._tokens.popitem(last=False)
        return token

    def resolve_token(self, token: str) -> Optional[Tuple[str, str]]:
        now = time.time()
        with self._lock:
            item = self._tokens.get(token)
            if not item:
                return None
            url, source_key, exp = item
            if exp <= now:
                self._tokens.pop(token, None)
                return None
            return url, source_key

    def put_warmed(self, url: str, content_type: str, data: bytes, keep_on_read: bool = True, final_url: str = "") -> None:
        if not url or not data or len(data) > self.max_bytes:
            return
        now = time.time()
        with self._lock:
            old = self._warmed.pop(url, None)
            if old:
                self._cur_bytes -= len(old.data)
            self._warmed[url] = WarmEntry(url, content_type, data, keep_on_read, now + self.ttl_sec, final_url=final_url or url)
            self._cur_bytes += len(data)
            self._evict_locked(now)

    def get_warmed(self, url: str, evict_large: bool = False) -> Optional[WarmEntry]:
        now = time.time()
        with self._lock:
            entry = self._warmed.get(url)
            if not entry:
                return None
            if entry.expire_at <= now:
                self._warmed.pop(url, None)
                self._cur_bytes -= len(entry.data)
                return None
            if evict_large and not entry.keep_on_read and len(entry.data) > 65536:
                self._warmed.pop(url, None)
                self._cur_bytes -= len(entry.data)
            else:
                self._warmed.move_to_end(url)
            return entry

    def register_shared(self, url: str, stream: SharedSegmentStream) -> None:
        with self._lock:
            old = self._active_flows.get(url)
            if old and old is not stream:
                old.fail()
            self._active_flows[url] = stream

    def get_shared(self, url: str) -> Optional[SharedSegmentStream]:
        now = time.time()
        with self._lock:
            stream = self._active_flows.get(url)
            if not stream:
                return None
            if now - stream.created_at > self.ttl_sec:
                self._active_flows.pop(url, None)
                stream.fail()
                return None
            return stream

    def unregister_shared(self, url: str, stream: SharedSegmentStream) -> None:
        with self._lock:
            if self._active_flows.get(url) is stream:
                self._active_flows.pop(url, None)

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "warmed_entries": len(self._warmed),
                "warmed_bytes": self._cur_bytes,
                "active_streams": len(self._active_flows),
                "registered_tokens": len(self._tokens),
            }

    def _evict_locked(self, now: float) -> None:
        expired = [k for k, v in self._warmed.items() if v.expire_at <= now]
        for k in expired:
            v = self._warmed.pop(k)
            self._cur_bytes -= len(v.data)
        while self._cur_bytes > self.max_bytes and self._warmed:
            _, v = self._warmed.popitem(last=False)
            self._cur_bytes -= len(v.data)
        if self._cur_bytes < 0:
            self._cur_bytes = 0


WARM_CACHE = WarmMediaCache()
