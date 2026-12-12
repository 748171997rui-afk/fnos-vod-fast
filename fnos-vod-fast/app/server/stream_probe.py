#!/usr/bin/env python3
"""
Stream Probe Engine (ported from Summer-Tv StreamProbe.java + ContentSafetyFilter.java).

Supports:
- LIGHT mode: fetch M3U8 -> strip ads -> 64KB Range probe of first real segment -> SPS real resolution.
- WARM mode: fetch M3U8 -> cache M3U8 & AES-128 Key -> full GET of first real segment into
  SharedSegmentStream while incrementally decoding SPS (16KB..192KB), then hand off remaining
  bytes to background thread so the player can grab segment 0 from NAS RAM instantly.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import ssl
import threading
import time
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from hls_filter import filter_playlist, is_master_playlist, select_best_variant
from sps_parser import UNKNOWN_QUALITY, VideoQuality, parse_segment_quality
from warm_cache import SharedSegmentStream, WARM_CACHE


DEFAULT_UA = "Mozilla/5.0 (Linux; Android 11; TV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
MAX_MANIFEST_BYTES = 512 * 1024
LIGHT_RANGE_BYTES = 64 * 1024
BENCHMARK_BYTES = 768 * 1024  # 768KB sustained throughput measurement
SPS_MAX_BYTES = 192 * 1024
SPS_STEP_BYTES = 16 * 1024

BLOCKED_ADULT_HOSTS = (
    "18xav.cc", "avple.", "missav.", "jable.", "madou.", "91porn.", "pornhub.", "xvideos.",
)

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE

_DRAIN_POOL = ThreadPoolExecutor(max_workers=6, thread_name_prefix="warm-drain")


@dataclass
class ProbeResult:
    playable: bool
    latency_ms: int
    reason: str
    quality: VideoQuality = UNKNOWN_QUALITY
    resolved_play_url: str = ""
    warmed_segment_url: str = ""
    ads_removed: int = 0
    ads_removed_sec: float = 0.0
    ad_evidences: List[str] = field(default_factory=list)
    total_duration_sec: float = 0.0
    is_hls: bool = False
    is_encrypted: bool = False
    speed_kbps: float = 0.0
    seek_latency_ms: int = 0
    avg_seg_sec: float = 0.0


def is_blocked_url(url: str) -> bool:
    host = (urlparse(url).netloc or "").lower()
    return any(b in host for b in BLOCKED_ADULT_HOSTS)


def is_direct_stream_url(url: str) -> bool:
    if not url:
        return False
    u = url.strip().lower()
    if not (u.startswith("http://") or u.startswith("https://")):
        return False
    clean = u.split("?", 1)[0].split("#", 1)[0]
    if clean.endswith((".m3u8", ".m3u", ".mp4", ".mkv", ".flv", ".ts", ".webm", ".mov")):
        return True
    return ".m3u8" in u


def is_hls_url(url: str) -> bool:
    if not url:
        return False
    u = url.strip().lower()
    clean = u.split("?", 1)[0].split("#", 1)[0]
    return clean.endswith((".m3u8", ".m3u")) or ".m3u8" in u


def _looks_like_html(content_type: str, data: bytes) -> bool:
    ct = (content_type or "").lower()
    if "text/html" in ct:
        return True
    head = data[:256].lstrip().lower()
    return head.startswith((b"<!doctype html", b"<html", b"<head", b"<body", b"<script", b"<?xml"))


def http_fetch_bytes(
    url: str,
    headers: Optional[Dict[str, str]] = None,
    max_bytes: int = MAX_MANIFEST_BYTES,
    use_range: bool = False,
    timeout: float = 3.5,
) -> Optional[Tuple[str, str, bytes]]:
    hdrs = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    if use_range and max_bytes > 0:
        hdrs["Range"] = f"bytes=0-{max_bytes - 1}"
    req = Request(url, headers=hdrs, method="GET")
    try:
        with urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
            code = getattr(resp, "status", 200)
            if code < 200 or code >= 300:
                return None
            final_url = resp.geturl() or url
            ct = resp.headers.get("Content-Type", "")
            data = resp.read(max_bytes)
            return final_url, ct, data
    except Exception:
        return None


def _drain_stream(url: str, content_type: str, resp, stream: SharedSegmentStream) -> None:
    try:
        while True:
            chunk = resp.read(16384)
            if not chunk:
                completed = stream.end()
                if completed:
                    WARM_CACHE.put_warmed(url, content_type, completed, keep_on_read=False)
                break
            if not stream.write(chunk):
                break
    except Exception:
        stream.fail()
    finally:
        WARM_CACHE.unregister_shared(url, stream)
        try:
            resp.close()
        except Exception:
            pass


def _prewarm_second_segment(seg_url: str, headers: Optional[Dict[str, str]], timeout: float) -> None:
    if not seg_url or WARM_CACHE.get_warmed(seg_url, evict_large=False):
        return
    fetched = http_fetch_bytes(seg_url, headers=headers, max_bytes=6 * 1024 * 1024, use_range=False, timeout=max(timeout, 5.0))
    if fetched and fetched[2] and not _looks_like_html(fetched[1], fetched[2]):
        WARM_CACHE.put_warmed(seg_url, fetched[1] or "video/mp2t", fetched[2], keep_on_read=False)


def _benchmark_segment(
    seg_url: str,
    headers: Optional[Dict[str, str]],
    max_bytes: int = BENCHMARK_BYTES,
    timeout: float = 3.5,
) -> Optional[Tuple[str, bytes, float, int]]:
    """Download up to max_bytes (strictly capped to ~2.2s body read) and measure sustained KB/s + TTFB ms."""
    for use_range in (True, False):
        hdrs = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
        if use_range:
            hdrs["Range"] = f"bytes=0-{max_bytes - 1}"
        if headers:
            hdrs.update(headers)
        req = Request(seg_url, headers=hdrs, method="GET")
        t_req = time.time()
        try:
            with urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
                code = getattr(resp, "status", 200)
                if code < 200 or code >= 300:
                    continue
                ct = resp.headers.get("Content-Type", "")
                buf = bytearray()
                t_first = 0.0
                deadline = time.time() + 2.2
                while len(buf) < max_bytes and time.time() < deadline:
                    chunk = resp.read(min(32768, max_bytes - len(buf)))
                    if not chunk:
                        break
                    if t_first == 0.0:
                        t_first = time.time()
                    buf.extend(chunk)
                if not buf:
                    continue
                t_end = time.time()
                ttfb_ms = int(((t_first or t_end) - t_req) * 1000)
                # Exclude DNS/TCP/TLS handshake when multiple chunks were read; measure pure transfer speed
                if t_first > 0 and (t_end - t_first) >= 0.02 and len(buf) > 32768:
                    elapsed_read = t_end - t_first
                else:
                    elapsed_read = max(0.02, t_end - t_req)
                speed_kbps = round((len(buf) / 1024.0) / elapsed_read, 1)
                return ct, bytes(buf), speed_kbps, ttfb_ms
        except Exception:
            continue
    return None


def _probe_and_warm_segment(
    seg_url: str,
    aes_key: Optional[bytes],
    aes_iv: Optional[bytes],
    headers: Optional[Dict[str, str]],
    resolved_play_url: str,
    ads_removed: int,
    ads_removed_sec: float,
    ad_evidences: List[str],
    total_dur: float,
    timeout: float,
    start_ts: float,
) -> ProbeResult:
    hdrs = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    req = Request(seg_url, headers=hdrs, method="GET")
    handoff = False
    resp = None
    try:
        resp = urlopen(req, timeout=timeout, context=_SSL_CTX)
        code = getattr(resp, "status", 200)
        if code < 200 or code >= 300:
            return ProbeResult(False, int((time.time() - start_ts) * 1000), f"http {code}")
        ct = resp.headers.get("Content-Type", "video/mp2t")
        clen = int(resp.headers.get("Content-Length", "-1") or "-1")

        shared = SharedSegmentStream(seg_url, content_type=ct, content_length=clen)
        WARM_CACHE.register_shared(seg_url, shared)

        head_buf = bytearray()
        next_sps = SPS_STEP_BYTES
        quality = UNKNOWN_QUALITY
        eof = False

        while len(head_buf) < SPS_MAX_BYTES:
            chunk = resp.read(8192)
            if not chunk:
                eof = True
                break
            if not head_buf and _looks_like_html(ct, chunk):
                shared.fail()
                WARM_CACHE.unregister_shared(seg_url, shared)
                return ProbeResult(False, int((time.time() - start_ts) * 1000), "segment is html")
            head_buf.extend(chunk)
            if not shared.write(chunk):
                WARM_CACHE.unregister_shared(seg_url, shared)
                break
            if len(head_buf) >= next_sps:
                quality = parse_segment_quality(bytes(head_buf), aes_key, aes_iv)
                if quality.is_known:
                    break
                next_sps += SPS_STEP_BYTES

        if not head_buf:
            shared.fail()
            WARM_CACHE.unregister_shared(seg_url, shared)
            return ProbeResult(False, int((time.time() - start_ts) * 1000), "empty segment")

        if not quality.is_known:
            quality = parse_segment_quality(bytes(head_buf), aes_key, aes_iv)

        if eof:
            completed = shared.end()
            if completed:
                WARM_CACHE.put_warmed(seg_url, ct, completed, keep_on_read=False)
            WARM_CACHE.unregister_shared(seg_url, shared)
        else:
            handoff = True
            _DRAIN_POOL.submit(_drain_stream, seg_url, ct, resp, shared)

        return ProbeResult(
            playable=True,
            latency_ms=int((time.time() - start_ts) * 1000),
            reason="ok",
            quality=quality,
            resolved_play_url=resolved_play_url,
            warmed_segment_url=seg_url,
            ads_removed=ads_removed,
            ads_removed_sec=ads_removed_sec,
            ad_evidences=ad_evidences,
            total_duration_sec=total_dur,
            is_hls=True,
            is_encrypted=aes_key is not None,
        )
    except Exception as exc:
        return ProbeResult(False, int((time.time() - start_ts) * 1000), str(exc)[:120])
    finally:
        if resp is not None and not handoff:
            try:
                resp.close()
            except Exception:
                pass


def probe_url(
    url: str,
    source_key: str = "",
    headers: Optional[Dict[str, str]] = None,
    mode: str = "light",
    enable_ad_filter: bool = True,
    min_vod_duration_sec: int = 90,
    timeout: float = 3.5,
) -> ProbeResult:
    start_ts = time.time()
    url = (url or "").strip()
    if not url:
        return ProbeResult(False, 0, "empty url")
    if is_blocked_url(url):
        return ProbeResult(False, 0, "blocked adult host")
    if not is_direct_stream_url(url):
        return ProbeResult(False, 0, "not direct stream url")

    if not is_hls_url(url):
        if mode == "benchmark":
            bm = _benchmark_segment(url, headers=headers, max_bytes=BENCHMARK_BYTES, timeout=timeout)
            elapsed = int((time.time() - start_ts) * 1000)
            if not bm:
                return ProbeResult(False, elapsed, "direct stream unreachable")
            ct, data, speed_kbps, _ttfb = bm
            if _looks_like_html(ct, data):
                return ProbeResult(False, elapsed, "response is html")
            q = parse_segment_quality(data)
            return ProbeResult(True, elapsed, "ok", quality=q, resolved_play_url=url, is_hls=False, speed_kbps=speed_kbps)
        fetched = http_fetch_bytes(url, headers=headers, max_bytes=LIGHT_RANGE_BYTES, use_range=True, timeout=timeout)
        elapsed = int((time.time() - start_ts) * 1000)
        if not fetched or not fetched[2]:
            return ProbeResult(False, elapsed, "direct stream unreachable")
        final_url, ct, data = fetched
        if _looks_like_html(ct, data):
            return ProbeResult(False, elapsed, "response is html")
        q = parse_segment_quality(data)
        return ProbeResult(True, elapsed, "ok", quality=q, resolved_play_url=final_url, is_hls=False)

    # HLS probing
    manifest = http_fetch_bytes(url, headers=headers, max_bytes=MAX_MANIFEST_BYTES, use_range=False, timeout=timeout)
    if not manifest:
        return ProbeResult(False, int((time.time() - start_ts) * 1000), "manifest unreachable")
    final_url, ct, raw_bytes = manifest
    text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
    if not text.startswith("#EXTM3U"):
        return ProbeResult(False, int((time.time() - start_ts) * 1000), "not m3u8")

    media_url = final_url
    media_text = text

    if is_master_playlist(text):
        sub_url = select_best_variant(text, final_url, prefer_1080p=True)
        if not sub_url:
            return ProbeResult(False, int((time.time() - start_ts) * 1000), "empty master playlist")
        sub = http_fetch_bytes(sub_url, headers=headers, max_bytes=MAX_MANIFEST_BYTES, use_range=False, timeout=timeout)
        if not sub:
            return ProbeResult(False, int((time.time() - start_ts) * 1000), "sub-playlist unreachable")
        media_url, ct, raw_bytes = sub
        media_text = raw_bytes.decode("utf-8", errors="ignore").lstrip("\ufeff")
        if not media_text.startswith("#EXTM3U"):
            return ProbeResult(False, int((time.time() - start_ts) * 1000), "invalid sub-playlist")

    if mode in ("warm", "light"):
        WARM_CACHE.put_warmed(media_url, ct or "application/vnd.apple.mpegurl", raw_bytes, keep_on_read=True, final_url=media_url)
        if url != media_url:
            WARM_CACHE.put_warmed(url, ct or "application/vnd.apple.mpegurl", raw_bytes, keep_on_read=True, final_url=media_url)

    fres = filter_playlist(media_text, media_url, source_key=source_key, enable_filter=enable_ad_filter)

    if min_vod_duration_sec > 0 and fres.total_duration > 0 and fres.total_duration < min_vod_duration_sec:
        return ProbeResult(
            False,
            int((time.time() - start_ts) * 1000),
            f"suspect short vod ({fres.total_duration:.1f}s < {min_vod_duration_sec}s)",
            total_duration_sec=fres.total_duration,
            is_hls=True,
        )

    seg = fres.first_segment
    if not seg or not seg.url:
        return ProbeResult(False, int((time.time() - start_ts) * 1000), "no segment in m3u8", is_hls=True)
    if is_blocked_url(seg.url):
        return ProbeResult(False, int((time.time() - start_ts) * 1000), "blocked adult segment host", is_hls=True)

    aes_key: Optional[bytes] = None
    if seg.aes_key_url:
        kres = http_fetch_bytes(seg.aes_key_url, headers=headers, max_bytes=64, use_range=False, timeout=timeout)
        if kres and len(kres[2]) == 16:
            aes_key = kres[2]
            if mode == "warm":
                WARM_CACHE.put_warmed(seg.aes_key_url, "application/octet-stream", aes_key, keep_on_read=True)

    if mode == "warm":
        if fres.second_segment_url:
            _DRAIN_POOL.submit(_prewarm_second_segment, fres.second_segment_url, headers, timeout)
        if fres.third_segment_url:
            _DRAIN_POOL.submit(_prewarm_second_segment, fres.third_segment_url, headers, timeout)
        res = _probe_and_warm_segment(
            seg_url=seg.url,
            aes_key=aes_key,
            aes_iv=seg.aes_iv,
            headers=headers,
            resolved_play_url=media_url,
            ads_removed=fres.removed_segments,
            ads_removed_sec=fres.removed_seconds,
            ad_evidences=fres.evidences,
            total_dur=fres.total_duration,
            timeout=timeout,
            start_ts=start_ts,
        )
        res.avg_seg_sec = fres.avg_seg_sec
        return res

    if mode == "benchmark":
        bm = _benchmark_segment(seg.url, headers=headers, max_bytes=BENCHMARK_BYTES, timeout=timeout)
        elapsed = int((time.time() - start_ts) * 1000)
        if not bm:
            return ProbeResult(False, elapsed, "segment unreachable", is_hls=True)
        seg_ct, seg_bytes, speed_kbps, _ttfb = bm
        if _looks_like_html(seg_ct, seg_bytes):
            return ProbeResult(False, elapsed, "segment is html", is_hls=True)
        quality = parse_segment_quality(seg_bytes, aes_key, seg.aes_iv)

        # Mid-segment seek check (50% position) to measure real seek latency
        seek_ms = 0
        if fres.mid_segment_url and fres.mid_segment_url != seg.url:
            t_seek = time.time()
            mid_res = http_fetch_bytes(
                fres.mid_segment_url,
                headers=headers,
                max_bytes=32768,
                use_range=True,
                timeout=min(timeout, 3.0),
            )
            if mid_res and mid_res[2] and not _looks_like_html(mid_res[1], mid_res[2]):
                seek_ms = int((time.time() - t_seek) * 1000)
            else:
                # Penalize score heavily without wiping out an otherwise playable source
                seek_ms = 5000

        return ProbeResult(
            playable=True,
            latency_ms=elapsed,
            reason="ok",
            quality=quality,
            resolved_play_url=media_url,
            ads_removed=fres.removed_segments,
            ads_removed_sec=fres.removed_seconds,
            ad_evidences=fres.evidences,
            total_duration_sec=fres.total_duration,
            is_hls=True,
            is_encrypted=aes_key is not None,
            speed_kbps=speed_kbps,
            seek_latency_ms=seek_ms,
            avg_seg_sec=fres.avg_seg_sec,
        )

    # LIGHT mode: 64KB Range probe
    seg_res = http_fetch_bytes(seg.url, headers=headers, max_bytes=LIGHT_RANGE_BYTES, use_range=True, timeout=timeout)
    elapsed = int((time.time() - start_ts) * 1000)
    if not seg_res or not seg_res[2]:
        return ProbeResult(False, elapsed, "segment unreachable", is_hls=True)
    _, seg_ct, seg_bytes = seg_res
    if _looks_like_html(seg_ct, seg_bytes):
        return ProbeResult(False, elapsed, "segment is html", is_hls=True)

    quality = parse_segment_quality(seg_bytes, aes_key, seg.aes_iv)
    return ProbeResult(
        playable=True,
        latency_ms=elapsed,
        reason="ok",
        quality=quality,
        resolved_play_url=media_url,
        ads_removed=fres.removed_segments,
        ads_removed_sec=fres.removed_seconds,
        ad_evidences=fres.evidences,
        total_duration_sec=fres.total_duration,
        is_hls=True,
        is_encrypted=aes_key is not None,
        avg_seg_sec=fres.avg_seg_sec,
    )
