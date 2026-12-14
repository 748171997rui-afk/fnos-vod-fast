#!/usr/bin/env python3
"""
HLS Strong-Evidence Ad Filter (ported from Summer-Tv PlaylistFilter.java).

Pipeline:
1. Safety guards (skip live streams / tiny playlists / encrypted non-AES-128 / byte-range).
2. 5 strong ad evidences:
   - CUE: #EXT-X-CUE-OUT .. #EXT-X-CUE-IN
   - MARKER: # ppvod-ad-injected
   - PATH: known ad path prefixes (e.g. /video/adjump/)
   - FINGERPRINT: known multi-segment ad duration fingerprints (tolerance 0.04s)
   - FOREIGN: short discontinuity blocks from a non-main directory (<= 60s when main share >= 80%)
3. Dual safety fuse: never drop > 15% of total segments or > 90s continuous run.
4. Manifest reconstruction:
   - Rewrite relative URLs to absolute URLs (so clients fetch segments directly from CDN).
   - RFC 8216 §5.2 AES-128 implicit IV explicit injection after segment drops.
   - Optional first-segment URL replacement (to serve pre-warmed segment from NAS RAM).
"""

from dataclasses import dataclass, field
import re
from typing import Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse


DEFAULT_GLOBAL_RULES = {
    "mainShare": 0.80,
    "maxDropRatio": 0.15,
    "maxRunSeconds": 90.0,
    "defaultForeignMaxSec": 60.0,
    "fingerprintTolerance": 0.04,
}

DEFAULT_SITE_RULES = [
    {
        "sourceKey": "bfzy",
        "hostKeywords": ["bfzy", "bfengbf", "baofeng"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [],
    },
    {
        "sourceKey": "dyttzy",
        "hostKeywords": ["dytt", "dianyingtiantang", "vipdytt"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [
            [5.567, 2.933, 5.7, 3.333, 1.533],
            [6.667, 2.133, 3.233, 3.733],
        ],
    },
    {
        "sourceKey": "ffzy",
        "hostKeywords": ["ffzy", "feifan"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [
            [4.866667, 3.333333, 5.6, 2.866667, 2.966667],
            [6.033333, 3.333333, 5.766667, 2.233333],
        ],
    },
    {
        "sourceKey": "360zy",
        "hostKeywords": ["360zy", "360zycdn"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [
            [5.0, 5.0, 5.0, 2.567],
        ],
    },
    {
        "sourceKey": "lzzy",
        "hostKeywords": ["lzi", "lzzy", "liangzi"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [],
    },
    {
        "sourceKey": "hongniu",
        "hostKeywords": ["hongniu", "hnts", "ymuuy"],
        "adPaths": ["/video/adjump/", "/adjump/"],
        "fingerprints": [],
    },
]

COMMON_AD_PATHS = ("/video/adjump/", "/adjump/", "/ad_ts/", "/ads/")

_EXTINF_RE = re.compile(r"^#EXTINF:\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
_SEQ_RE = re.compile(r"^#EXT-X-MEDIA-SEQUENCE:\s*(\d+)", re.IGNORECASE)
_KEY_METHOD_RE = re.compile(r"METHOD=([^,\s]+)", re.IGNORECASE)
_KEY_URI_RE = re.compile(r'URI="([^"]+)"', re.IGNORECASE)
_KEY_IV_RE = re.compile(r"IV=0x([0-9a-fA-F]+)", re.IGNORECASE)
_RES_RE = re.compile(r"RESOLUTION=(\d+)x(\d+)", re.IGNORECASE)
_BW_RE = re.compile(r"BANDWIDTH=(\d+)", re.IGNORECASE)


@dataclass
class KeyState:
    method: str = "NONE"
    uri_resolved: Optional[str] = None
    iv_hex: Optional[str] = None
    raw_line: str = ""

    @property
    def is_aes128(self) -> bool:
        return self.method.upper() == "AES-128" and bool(self.uri_resolved)


@dataclass
class Segment:
    index: int
    seq_num: int
    duration: float
    extinf_line: str
    url: str
    discontinuity_before: bool
    key: KeyState
    in_cue: bool = False
    ppvod_marked: bool = False
    drop_reason: str = ""


@dataclass
class FirstSegmentInfo:
    url: str
    duration: float
    aes_key_url: Optional[str] = None
    aes_iv: Optional[bytes] = None


@dataclass
class FilterResult:
    text: str
    modified: bool
    total_segments: int
    removed_segments: int
    removed_seconds: float
    total_duration: float
    evidences: List[str] = field(default_factory=list)
    first_segment: Optional[FirstSegmentInfo] = None
    second_segment_url: str = ""
    third_segment_url: str = ""
    mid_segment_url: str = ""
    avg_seg_sec: float = 0.0
    seg_urls: List[str] = field(default_factory=list)
    key_urls: List[str] = field(default_factory=list)


def is_master_playlist(text: str) -> bool:
    return "#EXT-X-STREAM-INF" in text


def select_best_variant(master_text: str, base_url: str, prefer_1080p: bool = True) -> Optional[str]:
    """Select the highest-quality variant (preferring >=1080P or highest resolution/bandwidth)."""
    lines = [ln.strip() for ln in master_text.splitlines() if ln.strip()]
    best_url = None
    best_score = -1
    for i, ln in enumerate(lines):
        if ln.upper().startswith("#EXT-X-STREAM-INF"):
            uri = None
            for j in range(i + 1, len(lines)):
                if not lines[j].startswith("#"):
                    uri = lines[j]
                    break
            if not uri:
                continue
            full_uri = urljoin(base_url, uri)
            res_m = _RES_RE.search(ln)
            bw_m = _BW_RE.search(ln)
            w = int(res_m.group(1)) if res_m else 0
            h = int(res_m.group(2)) if res_m else 0
            bw = int(bw_m.group(1)) if bw_m else 0
            score = max(w, h) * 10000 + (bw // 1000)
            if prefer_1080p and (h >= 1080 or w >= 1920):
                score += 50_000_000
            if score > best_score:
                best_score = score
                best_url = full_uri
    return best_url


def _dir_key(url: str) -> str:
    p = urlparse(url)
    path = p.path or "/"
    slash = path.rfind("/")
    parent = path[: slash + 1] if slash >= 0 else "/"
    return f"{p.netloc.lower()}{parent}"


def _match_site_rule(source_key: str, base_url: str) -> Dict:
    sk = (source_key or "").lower()
    host = (urlparse(base_url).netloc or "").lower()
    for rule in DEFAULT_SITE_RULES:
        if sk and rule["sourceKey"].lower() == sk:
            return rule
        for kw in rule.get("hostKeywords", []):
            if kw in host or (sk and kw in sk):
                return rule
    return {"adPaths": list(COMMON_AD_PATHS), "fingerprints": []}


def _parse_key_line(line: str, base_url: str) -> KeyState:
    m_method = _KEY_METHOD_RE.search(line)
    method = m_method.group(1).strip().upper() if m_method else "NONE"
    if method == "NONE":
        return KeyState("NONE", None, None, line)
    m_uri = _KEY_URI_RE.search(line)
    uri_resolved = urljoin(base_url, m_uri.group(1)) if m_uri else None
    m_iv = _KEY_IV_RE.search(line)
    iv_hex = m_iv.group(1).zfill(32)[-32:] if m_iv else None
    return KeyState(method, uri_resolved, iv_hex, line)


def _iv_bytes_for(seg: Segment) -> Optional[bytes]:
    if not seg.key.is_aes128:
        return None
    if seg.key.iv_hex:
        try:
            return bytes.fromhex(seg.key.iv_hex)
        except ValueError:
            pass
    return seg.seq_num.to_bytes(16, "big")


def _build_key_line(key: KeyState, seq_num: int, force_explicit_iv: bool) -> str:
    if not key.is_aes128:
        return key.raw_line
    iv_hex = key.iv_hex
    if not iv_hex and force_explicit_iv:
        iv_hex = f"{seq_num:032x}"
    if iv_hex:
        return f'#EXT-X-KEY:METHOD=AES-128,URI="{key.uri_resolved}",IV=0x{iv_hex}'
    return f'#EXT-X-KEY:METHOD=AES-128,URI="{key.uri_resolved}"'


def filter_playlist(
    text: str,
    base_url: str,
    source_key: str = "",
    enable_filter: bool = True,
    first_seg_override_url: Optional[str] = None,
    second_seg_override_url: Optional[str] = None,
    third_seg_override_url: Optional[str] = None,
    key_url_rewriter=None,
    seg_url_rewriter=None,
) -> FilterResult:
    """Parse, optionally filter ads, and rewrite HLS media playlist."""
    raw_lines = [ln.strip() for ln in text.lstrip("\ufeff").splitlines() if ln.strip()]
    header_lines: List[str] = []
    segments: List[Segment] = []

    media_seq = 0
    has_endlist = False
    has_byterange = False
    cur_key = KeyState()
    in_cue = False
    pending_disc = False
    pending_ppvod = False
    pending_extinf: Optional[Tuple[str, float]] = None

    for ln in raw_lines:
        upper = ln.upper()
        if upper.startswith("#EXT-X-MEDIA-SEQUENCE:"):
            m = _SEQ_RE.match(ln)
            if m:
                media_seq = int(m.group(1))
            header_lines.append(ln)
        elif upper.startswith("#EXT-X-ENDLIST"):
            has_endlist = True
        elif upper.startswith("#EXT-X-BYTERANGE"):
            has_byterange = True
        elif upper.startswith("#EXT-X-KEY:"):
            cur_key = _parse_key_line(ln, base_url)
        elif upper.startswith("#EXT-X-DISCONTINUITY"):
            pending_disc = True
        elif upper.startswith("#EXT-X-CUE-OUT"):
            in_cue = True
        elif upper.startswith("#EXT-X-CUE-IN"):
            in_cue = False
        elif "ppvod-ad-injected" in ln.lower():
            pending_ppvod = True
        elif upper.startswith("#EXTINF:"):
            m = _EXTINF_RE.match(ln)
            dur = float(m.group(1)) if m else 0.0
            pending_extinf = (ln, dur)
        elif ln.startswith("#"):
            if not segments and pending_extinf is None:
                header_lines.append(ln)
        else:
            if pending_extinf is not None:
                idx = len(segments)
                abs_url = urljoin(base_url, ln)
                segments.append(
                    Segment(
                        index=idx,
                        seq_num=media_seq + idx,
                        duration=pending_extinf[1],
                        extinf_line=pending_extinf[0],
                        url=abs_url,
                        discontinuity_before=pending_disc,
                        key=cur_key,
                        in_cue=in_cue,
                        ppvod_marked=pending_ppvod,
                    )
                )
                pending_extinf = None
                pending_disc = False
                pending_ppvod = False

    total_segs = len(segments)
    total_dur = sum(s.duration for s in segments)

    # Guardrails: skip filtering on live streams, tiny playlists, or byte-range
    can_filter = enable_filter and has_endlist and not has_byterange and total_segs >= 6
    evidences_hit: List[str] = []

    if can_filter:
        rule = _match_site_rule(source_key, base_url)
        ad_paths = set(COMMON_AD_PATHS) | set(rule.get("adPaths", []))
        fingerprints = rule.get("fingerprints", [])
        tol = DEFAULT_GLOBAL_RULES["fingerprintTolerance"]

        # 1. CUE-OUT..CUE-IN
        for s in segments:
            if s.in_cue and not s.drop_reason:
                s.drop_reason = "CUE"

        # 2. ppvod marker
        for s in segments:
            if s.ppvod_marked and not s.drop_reason:
                s.drop_reason = "MARKER"

        # 3. Strong ad path prefixes
        for s in segments:
            low_path = urlparse(s.url).path.lower()
            if any(p in low_path for p in ad_paths) and not s.drop_reason:
                s.drop_reason = "PATH"

        # 4. Duration fingerprints
        for fp in fingerprints:
            fp_len = len(fp)
            if fp_len == 0 or fp_len > total_segs:
                continue
            for i in range(total_segs - fp_len + 1):
                if all(abs(segments[i + k].duration - fp[k]) <= tol for k in range(fp_len)):
                    for k in range(fp_len):
                        if not segments[i + k].drop_reason:
                            segments[i + k].drop_reason = "FINGERPRINT"

        # 5. Foreign non-main-directory short discontinuity blocks
        dir_counts: Dict[str, int] = {}
        for s in segments:
            dk = _dir_key(s.url)
            dir_counts[dk] = dir_counts.get(dk, 0) + 1
        if dir_counts:
            main_dir, main_cnt = max(dir_counts.items(), key=lambda kv: kv[1])
            if main_cnt / total_segs >= DEFAULT_GLOBAL_RULES["mainShare"]:
                # Group by discontinuity blocks
                blocks: List[List[Segment]] = []
                cur_blk: List[Segment] = []
                for s in segments:
                    if s.discontinuity_before and cur_blk:
                        blocks.append(cur_blk)
                        cur_blk = [s]
                    else:
                        cur_blk.append(s)
                if cur_blk:
                    blocks.append(cur_blk)
                for blk in blocks:
                    blk_dur = sum(x.duration for x in blk)
                    if blk_dur <= DEFAULT_GLOBAL_RULES["defaultForeignMaxSec"]:
                        if all(_dir_key(x.url) != main_dir for x in blk):
                            for x in blk:
                                if not x.drop_reason:
                                    x.drop_reason = "FOREIGN"

        # Dual safety fuse: total dropped <= 15% and max continuous dropped run <= 90s
        dropped = [s for s in segments if s.drop_reason]
        max_run_sec = 0.0
        cur_run_sec = 0.0
        for s in segments:
            if s.drop_reason:
                cur_run_sec += s.duration
                if cur_run_sec > max_run_sec:
                    max_run_sec = cur_run_sec
            else:
                cur_run_sec = 0.0

        if (len(dropped) / total_segs) > DEFAULT_GLOBAL_RULES["maxDropRatio"] or max_run_sec > DEFAULT_GLOBAL_RULES["maxRunSeconds"]:
            for s in segments:
                s.drop_reason = ""
        else:
            evidences_hit = sorted(set(s.drop_reason for s in dropped))

    kept = [s for s in segments if not s.drop_reason]
    removed_count = total_segs - len(kept)
    removed_sec = sum(s.duration for s in segments if s.drop_reason)
    modified = removed_count > 0

    first_info: Optional[FirstSegmentInfo] = None
    if kept:
        s0 = kept[0]
        first_info = FirstSegmentInfo(
            url=s0.url,
            duration=s0.duration,
            aes_key_url=s0.key.uri_resolved if s0.key.is_aes128 else None,
            aes_iv=_iv_bytes_for(s0),
        )

    # Reconstruct playlist with absolute URLs & explicit AES-128 IVs after drops
    out: List[str] = []
    if not header_lines or not header_lines[0].upper().startswith("#EXTM3U"):
        out.append("#EXTM3U")
    for h in header_lines:
        out.append(h)

    last_key_line = ""
    prev_kept_index = -1
    kept_urls: List[str] = []
    seen_keys: List[str] = []
    for i, s in enumerate(kept):
        need_disc = s.discontinuity_before or (prev_kept_index >= 0 and s.index != prev_kept_index + 1)
        if i > 0 and need_disc:
            out.append("#EXT-X-DISCONTINUITY")

        needs_explicit_iv = modified and s.key.is_aes128 and not s.key.iv_hex
        key_obj = s.key
        if key_obj.is_aes128 and key_obj.uri_resolved:
            if key_obj.uri_resolved not in seen_keys:
                seen_keys.append(key_obj.uri_resolved)
            if key_url_rewriter:
                key_obj = KeyState(
                    key_obj.method,
                    key_url_rewriter(key_obj.uri_resolved),
                    key_obj.iv_hex,
                    key_obj.raw_line,
                )
        key_line = _build_key_line(key_obj, s.seq_num, needs_explicit_iv)
        if key_line and (key_line != last_key_line or needs_explicit_iv):
            out.append(key_line)
            last_key_line = key_line

        out.append(s.extinf_line)
        kept_urls.append(s.url)
        if seg_url_rewriter is not None:
            out.append(seg_url_rewriter(i, s.url))
        elif i == 0 and first_seg_override_url:
            out.append(first_seg_override_url)
        elif i == 1 and second_seg_override_url:
            out.append(second_seg_override_url)
        elif i == 2 and third_seg_override_url:
            out.append(third_seg_override_url)
        else:
            out.append(s.url)
        prev_kept_index = s.index

    if has_endlist:
        out.append("#EXT-X-ENDLIST")

    second_url = kept[1].url if len(kept) >= 2 else ""
    third_url = kept[2].url if len(kept) >= 3 else ""
    mid_url = kept[len(kept) // 2].url if len(kept) >= 4 else ""
    avg_seg = round(sum(s.duration for s in kept) / len(kept), 2) if kept else 0.0

    return FilterResult(
        text="\n".join(out) + "\n",
        modified=modified,
        total_segments=total_segs,
        removed_segments=removed_count,
        removed_seconds=round(removed_sec, 2),
        total_duration=round(total_dur, 2),
        evidences=evidences_hit,
        first_segment=first_info,
        second_segment_url=second_url,
        third_segment_url=third_url,
        mid_segment_url=mid_url,
        avg_seg_sec=avg_seg,
        seg_urls=kept_urls,
        key_urls=seen_keys,
    )
