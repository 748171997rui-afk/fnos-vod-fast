#!/usr/bin/env python3
"""
Pure-Python real video resolution parser (SPS decoder) + AES-128 CBC head decryptor.
Ported from Summer-Tv PictureSizeParser.java with zero external dependencies.

Supports:
1. Pure-Python AES-128 CBC decryption for encrypted HLS segments (16B aligned).
2. MPEG-TS sync detection (0x47 with 188/192 stride, penetrates fake PNG/GIF headers in first 2048B)
   and PID-grouped video PES reassembly.
3. H.264 (AVC) & H.265 (HEVC) SPS Exp-Golomb bit-level decoding (with crop windows).
4. MP4 moov/trak/mdia/minf/stbl/stsd (avcC / hvcC / visual sample entry width/height).
5. Raw Annex-B fallback.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


@dataclass(frozen=True)
class VideoQuality:
    width: int
    height: int
    codec: str = ""

    @property
    def is_known(self) -> bool:
        return self.width >= 64 and self.height >= 64

    @property
    def short_side(self) -> int:
        return min(self.width, self.height)

    @property
    def long_side(self) -> int:
        return max(self.width, self.height)

    @property
    def is_4k(self) -> bool:
        return self.is_known and (self.short_side >= 2000 or self.long_side >= 3800)

    @property
    def is_1080p(self) -> bool:
        # Allow slight crop (e.g., 1920x800 cinemascope or 1920x1072 / 1440x1080)
        return self.is_known and (self.short_side >= 1040 or self.long_side >= 1880)

    @property
    def is_720p(self) -> bool:
        return self.is_known and (self.short_side >= 680 or self.long_side >= 1240)

    @property
    def tier(self) -> str:
        if not self.is_known:
            return "UNKNOWN"
        if self.is_4k:
            return "4K"
        if self.is_1080p:
            return "1080P"
        if self.is_720p:
            return "720P"
        return "SD"

    @property
    def tier_rank(self) -> int:
        return {"UNKNOWN": 0, "SD": 1, "720P": 2, "1080P": 3, "4K": 4}.get(self.tier, 0)

    def label(self) -> str:
        if not self.is_known:
            return "未知"
        c = f" {self.codec}" if self.codec else ""
        return f"{self.width}x{self.height} ({self.tier}{c})"


UNKNOWN_QUALITY = VideoQuality(0, 0, "")

MIN_DIM = 64
MAX_DIM = 16384
MAX_SYNC_SEARCH = 2048
MAX_PID_BUFFER = 128 * 1024


# ---------------------------------------------------------------------------
# Pure-Python AES-128 CBC Decryptor (for encrypted HLS TS head)
# ---------------------------------------------------------------------------

_SBOX = [
    0x63,0x7c,0x77,0x7b,0xf2,0x6b,0x6f,0xc5,0x30,0x01,0x67,0x2b,0xfe,0xd7,0xab,0x76,
    0xca,0x82,0xc9,0x7d,0xfa,0x59,0x47,0xf0,0xad,0xd4,0xa2,0xaf,0x9c,0xa4,0x72,0xc0,
    0xb7,0xfd,0x93,0x26,0x36,0x3f,0xf7,0xcc,0x34,0xa5,0xe5,0xf1,0x71,0xd8,0x31,0x15,
    0x04,0xc7,0x23,0xc3,0x18,0x96,0x05,0x9a,0x07,0x12,0x80,0xe2,0xeb,0x27,0xb2,0x75,
    0x09,0x83,0x2c,0x1a,0x1b,0x6e,0x5a,0xa0,0x52,0x3b,0xd6,0xb3,0x29,0xe3,0x2f,0x84,
    0x53,0xd1,0x00,0xed,0x20,0xfc,0xb1,0x5b,0x6a,0xcb,0xbe,0x39,0x4a,0x4c,0x58,0xcf,
    0xd0,0xef,0xaa,0xfb,0x43,0x4d,0x33,0x85,0x45,0xf9,0x02,0x7f,0x50,0x3c,0x9f,0xa8,
    0x51,0xa3,0x40,0x8f,0x92,0x9d,0x38,0xf5,0xbc,0xb6,0xda,0x21,0x10,0xff,0xf3,0xd2,
    0xcd,0x0c,0x13,0xec,0x5f,0x97,0x44,0x17,0xc4,0xa7,0x7e,0x3d,0x64,0x5d,0x19,0x73,
    0x60,0x81,0x4f,0xdc,0x22,0x2a,0x90,0x88,0x46,0xee,0xb8,0x14,0xde,0x5e,0x0b,0xdb,
    0xe0,0x32,0x3a,0x0a,0x49,0x06,0x24,0x5c,0xc2,0xd3,0xac,0x62,0x91,0x95,0xe4,0x79,
    0xe7,0xc8,0x37,0x6d,0x8d,0xd5,0x4e,0xa9,0x6c,0x56,0xf4,0xea,0x65,0x7a,0xae,0x08,
    0xba,0x78,0x25,0x2e,0x1c,0xa6,0xb4,0xc6,0xe8,0xdd,0x74,0x1f,0x4b,0xbd,0x8b,0x8a,
    0x70,0x3e,0xb5,0x66,0x48,0x03,0xf6,0x0e,0x61,0x35,0x57,0xb9,0x86,0xc1,0x1d,0x9e,
    0xe1,0xf8,0x98,0x11,0x69,0xd9,0x8e,0x94,0x9b,0x1e,0x87,0xe9,0xce,0x55,0x28,0xdf,
    0x8c,0xa1,0x89,0x0d,0xbf,0xe6,0x42,0x68,0x41,0x99,0x2d,0x0f,0xb0,0x54,0xbb,0x16,
]
_INV_SBOX = [0] * 256
for _i, _v in enumerate(_SBOX):
    _INV_SBOX[_v] = _i

_RCON = [0x00, 0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1B, 0x36]


def _gmul_table(factor: int) -> List[int]:
    tbl = [0] * 256
    for i in range(256):
        p = 0
        a = i
        b = factor
        for _ in range(8):
            if b & 1:
                p ^= a
            hi = a & 0x80
            a = (a << 1) & 0xFF
            if hi:
                a ^= 0x1B
            b >>= 1
        tbl[i] = p
    return tbl


_M9 = _gmul_table(9)
_M11 = _gmul_table(11)
_M13 = _gmul_table(13)
_M14 = _gmul_table(14)


def _aes128_expand_key(key16: bytes) -> List[List[int]]:
    w = [list(key16[i : i + 4]) for i in range(0, 16, 4)]
    for i in range(4, 44):
        temp = w[i - 1][:]
        if i % 4 == 0:
            temp = [_SBOX[temp[1]] ^ _RCON[i // 4], _SBOX[temp[2]], _SBOX[temp[3]], _SBOX[temp[0]]]
        w.append([w[i - 4][j] ^ temp[j] for j in range(4)])
    rks = []
    for r in range(11):
        rk = []
        for c in range(4):
            rk.extend(w[r * 4 + c])
        rks.append(rk)
    return rks


def _aes128_decrypt_block(block: bytes, rks: List[List[int]]) -> bytes:
    s = [block[i] ^ rks[10][i] for i in range(16)]
    for r in range(9, 0, -1):
        # InvShiftRows + InvSubBytes
        t = [
            _INV_SBOX[s[0]],  _INV_SBOX[s[13]], _INV_SBOX[s[10]], _INV_SBOX[s[7]],
            _INV_SBOX[s[4]],  _INV_SBOX[s[1]],  _INV_SBOX[s[14]], _INV_SBOX[s[11]],
            _INV_SBOX[s[8]],  _INV_SBOX[s[5]],  _INV_SBOX[s[2]],  _INV_SBOX[s[15]],
            _INV_SBOX[s[12]], _INV_SBOX[s[9]],  _INV_SBOX[s[6]],  _INV_SBOX[s[3]],
        ]
        rk = rks[r]
        for i in range(16):
            t[i] ^= rk[i]
        # InvMixColumns
        s = [0] * 16
        for c in range(0, 16, 4):
            a0, a1, a2, a3 = t[c], t[c + 1], t[c + 2], t[c + 3]
            s[c]     = _M14[a0] ^ _M11[a1] ^ _M13[a2] ^ _M9[a3]
            s[c + 1] = _M9[a0]  ^ _M14[a1] ^ _M11[a2] ^ _M13[a3]
            s[c + 2] = _M13[a0] ^ _M9[a1]  ^ _M14[a2] ^ _M11[a3]
            s[c + 3] = _M11[a0] ^ _M13[a1] ^ _M9[a2]  ^ _M14[a3]
    rk0 = rks[0]
    out = bytes([
        _INV_SBOX[s[0]]  ^ rk0[0],  _INV_SBOX[s[13]] ^ rk0[1],
        _INV_SBOX[s[10]] ^ rk0[2],  _INV_SBOX[s[7]]  ^ rk0[3],
        _INV_SBOX[s[4]]  ^ rk0[4],  _INV_SBOX[s[1]]  ^ rk0[5],
        _INV_SBOX[s[14]] ^ rk0[6],  _INV_SBOX[s[11]] ^ rk0[7],
        _INV_SBOX[s[8]]  ^ rk0[8],  _INV_SBOX[s[5]]  ^ rk0[9],
        _INV_SBOX[s[2]]  ^ rk0[10], _INV_SBOX[s[15]] ^ rk0[11],
        _INV_SBOX[s[12]] ^ rk0[12], _INV_SBOX[s[9]]  ^ rk0[13],
        _INV_SBOX[s[6]]  ^ rk0[14], _INV_SBOX[s[3]]  ^ rk0[15],
    ])
    return out


def aes128_cbc_decrypt_head(raw: bytes, key16: bytes, iv16: bytes, max_bytes: int = 32768) -> Optional[bytes]:
    """Decrypt up to max_bytes (16B aligned) of AES-128-CBC ciphertext."""
    if not raw or not key16 or not iv16 or len(key16) != 16 or len(iv16) != 16:
        return None
    aligned = (min(len(raw), max_bytes) // 16) * 16
    if aligned < 16:
        return None
    rks = _aes128_expand_key(key16)
    out = bytearray(aligned)
    prev = iv16
    for off in range(0, aligned, 16):
        blk = raw[off : off + 16]
        dec = _aes128_decrypt_block(blk, rks)
        for i in range(16):
            out[off + i] = dec[i] ^ prev[i]
        prev = blk
    return bytes(out)


# ---------------------------------------------------------------------------
# Bit Reader & RBSP Unescaping for H.264 / HEVC SPS
# ---------------------------------------------------------------------------

def _rbsp_unescape(nal: bytes, start: int, end: int) -> bytes:
    out = bytearray()
    zeros = 0
    i = start
    while i < end:
        b = nal[i]
        if zeros == 2 and b == 0x03:
            zeros = 0
            i += 1
            continue
        out.append(b)
        zeros = zeros + 1 if b == 0 else 0
        i += 1
    return bytes(out)


class _BitReader:
    __slots__ = ("data", "bit_pos", "total_bits")

    def __init__(self, data: bytes):
        self.data = data
        self.bit_pos = 0
        self.total_bits = len(data) * 8

    def remaining(self) -> int:
        return self.total_bits - self.bit_pos

    def read_bit(self) -> int:
        if self.bit_pos >= self.total_bits:
            raise ValueError("EOF")
        b = (self.data[self.bit_pos >> 3] >> (7 - (self.bit_pos & 7))) & 1
        self.bit_pos += 1
        return b

    def read_bits(self, n: int) -> int:
        if n == 0:
            return 0
        if self.bit_pos + n > self.total_bits:
            raise ValueError("EOF")
        val = 0
        for _ in range(n):
            val = (val << 1) | ((self.data[self.bit_pos >> 3] >> (7 - (self.bit_pos & 7))) & 1)
            self.bit_pos += 1
        return val

    def skip_bits(self, n: int) -> None:
        if self.bit_pos + n > self.total_bits:
            raise ValueError("EOF")
        self.bit_pos += n

    def read_ue(self) -> int:
        zeros = 0
        while self.read_bit() == 0:
            zeros += 1
            if zeros > 31:
                raise ValueError("UE overflow")
        if zeros == 0:
            return 0
        return (1 << zeros) - 1 + self.read_bits(zeros)

    def read_se(self) -> int:
        ue = self.read_ue()
        return (ue + 1) >> 1 if (ue & 1) else -(ue >> 1)


def _valid_dims(w: int, h: int) -> bool:
    return MIN_DIM <= w <= MAX_DIM and MIN_DIM <= h <= MAX_DIM


def parse_h264_sps(nal_body: bytes) -> VideoQuality:
    """Parse H.264 SPS NAL unit (excluding 1-byte NAL header)."""
    try:
        rbsp = _rbsp_unescape(nal_body, 0, len(nal_body))
        br = _BitReader(rbsp)
        profile_idc = br.read_bits(8)
        br.skip_bits(8)  # constraint flags + reserved
        br.skip_bits(8)  # level_idc
        br.read_ue()     # seq_parameter_set_id

        chroma_format_idc = 1
        if profile_idc in (100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135):
            chroma_format_idc = br.read_ue()
            if chroma_format_idc == 3:
                br.skip_bits(1)  # separate_colour_plane_flag
            br.read_ue()  # bit_depth_luma_minus8
            br.read_ue()  # bit_depth_chroma_minus8
            br.skip_bits(1)  # qpprime_y_zero_transform_bypass_flag
            if br.read_bit():  # seq_scaling_matrix_present_flag
                cnt = 8 if chroma_format_idc != 3 else 12
                for i in range(cnt):
                    if br.read_bit():
                        size = 16 if i < 6 else 64
                        last_scale = 8
                        next_scale = 8
                        for _ in range(size):
                            if next_scale != 0:
                                delta = br.read_se()
                                next_scale = (last_scale + delta + 256) % 256
                            last_scale = last_scale if next_scale == 0 else next_scale

        br.read_ue()  # log2_max_frame_num_minus4
        pic_order_cnt_type = br.read_ue()
        if pic_order_cnt_type == 0:
            br.read_ue()
        elif pic_order_cnt_type == 1:
            br.skip_bits(1)
            br.read_se()
            br.read_se()
            n_ref = br.read_ue()
            for _ in range(min(n_ref, 256)):
                br.read_se()

        br.read_ue()  # max_num_ref_frames
        br.skip_bits(1)  # gaps_in_frame_num_value_allowed_flag
        pic_width_in_mbs_minus1 = br.read_ue()
        pic_height_in_map_units_minus1 = br.read_ue()
        frame_mbs_only_flag = br.read_bit()
        if not frame_mbs_only_flag:
            br.skip_bits(1)  # mb_adaptive_frame_field_flag
        br.skip_bits(1)  # direct_8x8_inference_flag

        crop_left = crop_right = crop_top = crop_bottom = 0
        if br.read_bit():  # frame_cropping_flag
            crop_left = br.read_ue()
            crop_right = br.read_ue()
            crop_top = br.read_ue()
            crop_bottom = br.read_ue()

        width = (pic_width_in_mbs_minus1 + 1) * 16
        height = (2 - frame_mbs_only_flag) * (pic_height_in_map_units_minus1 + 1) * 16

        if chroma_format_idc == 0:
            crop_unit_x = 1
            crop_unit_y = 2 - frame_mbs_only_flag
        else:
            sub_w = 2 if chroma_format_idc in (1, 2) else 1
            sub_h = 2 if chroma_format_idc == 1 else 1
            crop_unit_x = sub_w
            crop_unit_y = sub_h * (2 - frame_mbs_only_flag)

        width -= (crop_left + crop_right) * crop_unit_x
        height -= (crop_top + crop_bottom) * crop_unit_y

        if _valid_dims(width, height):
            return VideoQuality(width, height, "H.264")
    except Exception:
        pass
    return UNKNOWN_QUALITY


def parse_hevc_sps(nal_body: bytes) -> VideoQuality:
    """Parse HEVC (H.265) SPS NAL unit (excluding 2-byte NAL header)."""
    try:
        rbsp = _rbsp_unescape(nal_body, 0, len(nal_body))
        br = _BitReader(rbsp)
        br.skip_bits(4)  # sps_video_parameter_set_id
        max_sub_layers_minus1 = br.read_bits(3)
        br.skip_bits(1)  # sps_temporal_id_nesting_flag

        # profile_tier_level(1, max_sub_layers_minus1)
        br.skip_bits(2 + 1 + 5 + 32 + 4 + 44 + 8)  # 96 bits
        sub_profile_present = []
        sub_level_present = []
        for _ in range(max_sub_layers_minus1):
            sub_profile_present.append(br.read_bit())
            sub_level_present.append(br.read_bit())
        if max_sub_layers_minus1 > 0:
            for _ in range(max_sub_layers_minus1, 8):
                br.skip_bits(2)
        for i in range(max_sub_layers_minus1):
            if sub_profile_present[i]:
                br.skip_bits(88)
            if sub_level_present[i]:
                br.skip_bits(8)

        br.read_ue()  # sps_seq_parameter_set_id
        chroma_format_idc = br.read_ue()
        if chroma_format_idc == 3:
            br.skip_bits(1)  # separate_colour_plane_flag
        width = br.read_ue()
        height = br.read_ue()

        if br.read_bit():  # conformance_window_flag
            left = br.read_ue()
            right = br.read_ue()
            top = br.read_ue()
            bottom = br.read_ue()
            sub_w = 2 if chroma_format_idc in (1, 2) else 1
            sub_h = 2 if chroma_format_idc == 1 else 1
            width -= (left + right) * sub_w
            height -= (top + bottom) * sub_h

        if _valid_dims(width, height):
            return VideoQuality(width, height, "HEVC")
    except Exception:
        pass
    return UNKNOWN_QUALITY


# ---------------------------------------------------------------------------
# Annex-B, MPEG-TS, and MP4 Container Parsers
# ---------------------------------------------------------------------------

def parse_annex_b(buf: bytes) -> VideoQuality:
    n = len(buf)
    i = 0
    while i < n - 4:
        # Find 0x000001 or 0x00000001
        idx = buf.find(b"\x00\x00\x01", i)
        if idx < 0:
            break
        nal_start = idx + 3
        if nal_start >= n:
            break
        next_idx = buf.find(b"\x00\x00\x01", nal_start)
        nal_end = next_idx if next_idx > 0 else n
        if nal_end > nal_start and buf[nal_end - 1] == 0:
            nal_end -= 1

        b0 = buf[nal_start]
        # H.264 SPS: nal_unit_type == 7 and forbidden_zero_bit == 0
        if (b0 & 0x80) == 0 and (b0 & 0x1F) == 7 and nal_end - nal_start >= 4:
            q = parse_h264_sps(buf[nal_start + 1 : nal_end])
            if q.is_known:
                return q
        # HEVC SPS: nal_unit_type == 33 (b0 >> 1 & 0x3F) == 33
        if (b0 & 0x80) == 0 and ((b0 >> 1) & 0x3F) == 33 and nal_end - nal_start >= 16:
            q = parse_hevc_sps(buf[nal_start + 2 : nal_end])
            if q.is_known:
                return q
        i = nal_start
    return UNKNOWN_QUALITY


def _find_ts_sync(data: bytes) -> Tuple[int, int]:
    """Return (offset, packet_size) for 188 or 192 byte MPEG-TS packets."""
    limit = min(len(data), MAX_SYNC_SEARCH)
    for stride in (188, 192):
        for off in range(limit):
            if data[off] == 0x47:
                if off + stride * 2 < len(data) and data[off + stride] == 0x47 and data[off + stride * 2] == 0x47:
                    return off, stride
    return -1, 0


def parse_ts(data: bytes) -> VideoQuality:
    off, stride = _find_ts_sync(data)
    if off < 0:
        return UNKNOWN_QUALITY

    pid_bufs: Dict[int, bytearray] = {}
    n = len(data)
    pos = off
    while pos + 188 <= n:
        if data[pos] != 0x47:
            pos += 1
            continue
        pid = ((data[pos + 1] & 0x1F) << 8) | data[pos + 2]
        # Skip PAT(0), CAT(1), TSDT(2), NULL(0x1FFF), SI(<=0x1F)
        if pid >= 0x20 and pid != 0x1FFF:
            pusi = (data[pos + 1] & 0x40) != 0
            afc = (data[pos + 3] >> 4) & 0x03
            pay_off = 4
            if afc in (2, 3):
                if pos + 4 < n:
                    pay_off = 5 + data[pos + 4]
            if afc in (1, 3) and pay_off < 188:
                payload = data[pos + pay_off : pos + 188]
                # If PUSI, strip PES header when it's a video stream (0xE0..0xEF)
                if pusi and len(payload) >= 9 and payload[0] == 0 and payload[1] == 0 and payload[2] == 1:
                    stream_id = payload[3]
                    if 0xE0 <= stream_id <= 0xEF:
                        pes_hdr_len = 9 + payload[8]
                        payload = payload[pes_hdr_len:] if pes_hdr_len < len(payload) else b""
                    else:
                        payload = b""
                if payload:
                    buf = pid_bufs.get(pid)
                    if buf is None:
                        buf = bytearray()
                        pid_bufs[pid] = buf
                    if len(buf) < MAX_PID_BUFFER:
                        buf.extend(payload)
                        if len(buf) >= 1024 and len(buf) % 4096 < len(payload):
                            q = parse_annex_b(bytes(buf))
                            if q.is_known:
                                return q
        pos += stride

    for buf in pid_bufs.values():
        if len(buf) >= 16:
            q = parse_annex_b(bytes(buf))
            if q.is_known:
                return q
    return UNKNOWN_QUALITY


def parse_mp4(data: bytes) -> VideoQuality:
    """Quick MP4 box scanner for avcC / hvcC / visual sample entry dimensions."""
    n = len(data)
    if n < 16 or data[4:8] not in (b"ftyp", b"moov", b"mdat", b"free", b"wide"):
        return UNKNOWN_QUALITY

    # Direct scan for avcC or hvcC box (fast & resilient to partial 64KB Range reads)
    for box_tag in (b"avcC", b"hvcC"):
        idx = data.find(box_tag)
        if idx >= 4 and idx + 12 < n:
            box_size = int.from_bytes(data[idx - 4 : idx], "big")
            end = min(n, idx - 4 + box_size) if box_size > 8 else n
            body = data[idx + 4 : end]
            if box_tag == b"avcC" and len(body) >= 8:
                num_sps = body[5] & 0x1F
                p = 6
                for _ in range(num_sps):
                    if p + 2 > len(body):
                        break
                    sps_len = int.from_bytes(body[p : p + 2], "big")
                    p += 2
                    if p + sps_len <= len(body) and sps_len >= 4:
                        q = parse_h264_sps(body[p + 1 : p + sps_len])
                        if q.is_known:
                            return q
                    p += sps_len
            elif box_tag == b"hvcC" and len(body) >= 24:
                num_arrays = body[22]
                p = 23
                for _ in range(num_arrays):
                    if p + 3 > len(body):
                        break
                    nal_type = body[p] & 0x3F
                    num_nalus = int.from_bytes(body[p + 1 : p + 3], "big")
                    p += 3
                    for _ in range(num_nalus):
                        if p + 2 > len(body):
                            break
                        nal_len = int.from_bytes(body[p : p + 2], "big")
                        p += 2
                        if nal_type == 33 and p + nal_len <= len(body) and nal_len >= 16:
                            q = parse_hevc_sps(body[p + 2 : p + nal_len])
                            if q.is_known:
                                return q
                        p += nal_len

    # Fallback: visual sample entry (avc1/hvc1/hev1/mp4v) width/height at offset +24/+26
    for codec_tag, codec_name in ((b"avc1", "H.264"), (b"hvc1", "HEVC"), (b"hev1", "HEVC"), (b"mp4v", "MPEG4")):
        idx = data.find(codec_tag)
        if idx >= 4 and idx + 30 < n:
            w = int.from_bytes(data[idx + 28 : idx + 30], "big")
            h = int.from_bytes(data[idx + 30 : idx + 32], "big")
            if _valid_dims(w, h):
                return VideoQuality(w, h, codec_name)
    return UNKNOWN_QUALITY


def parse_segment_quality(
    data: bytes,
    aes_key: Optional[bytes] = None,
    aes_iv: Optional[bytes] = None,
) -> VideoQuality:
    """Parse real video resolution from raw (or AES-128 encrypted) first-segment bytes."""
    if not data or len(data) < 16:
        return UNKNOWN_QUALITY
    buf = data
    if aes_key and aes_iv and len(aes_key) == 16 and len(aes_iv) == 16:
        dec = aes128_cbc_decrypt_head(data, aes_key, aes_iv, max_bytes=49152)
        if not dec:
            return UNKNOWN_QUALITY
        buf = dec

    q = parse_mp4(buf)
    if q.is_known:
        return q
    q = parse_ts(buf)
    if q.is_known:
        return q
    return parse_annex_b(buf)
