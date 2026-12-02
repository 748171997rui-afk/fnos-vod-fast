#!/usr/bin/env python3
"""
Build a valid fnOS .fpk package on Windows/Linux/macOS with zero external dependencies.
Generates crisp coral-orange play-bolt PNG icons, creates app.tgz, writes MD5 checksum to
manifest, normalizes LF line endings and permissions, and outputs dist/fnos-vod-fast-<version>.fpk.
"""

import hashlib
import io
import math
import re
import struct
import tarfile
import zlib
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
PKG_DIR = ROOT_DIR / "fnos-vod-fast"
DIST_DIR = ROOT_DIR / "dist"


def make_png_icon(size: int) -> bytes:
    """Generate a coral-orange gradient rounded-square play icon PNG using pure stdlib."""
    raw_rows = bytearray()
    cx = (size - 1) / 2.0
    cy = (size - 1) / 2.0

    for y in range(size):
        raw_rows.append(0)
        for x in range(size):
            dx = x - cx
            dy = y - cy

            corner_r = size * 0.22
            bx = max(abs(dx) - (size * 0.48 - corner_r), 0.0)
            by = max(abs(dy) - (size * 0.48 - corner_r), 0.0)
            in_bg = math.hypot(bx, by) <= corner_r
            if not in_bg:
                raw_rows.extend((0, 0, 0, 0))
                continue

            t = (x + y) / (2.0 * size)
            # Coral-orange (#ff8a50) -> rose (#f43f5e) -> deep slate (#1e293b)
            r = int(255 * (1 - 0.15 * t))
            g = int(138 * (1 - 0.55 * t) + 63 * 0.55 * t)
            b = int(80 * (1 - 0.4 * t) + 94 * 0.4 * t)

            # White right-pointing play triangle in center
            px = dx / size
            py = dy / size
            in_play = (-0.16 <= px <= 0.24) and (abs(py) <= (0.24 - px) * 0.62)
            if in_play:
                r, g, b = 250, 250, 252

            raw_rows.extend((max(0, min(255, r)), max(0, min(255, g)), max(0, min(255, b)), 255))

    def png_chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0)
    idat = zlib.compress(bytes(raw_rows), level=9)
    return b"\x89PNG\r\n\x1a\n" + png_chunk(b"IHDR", ihdr) + png_chunk(b"IDAT", idat) + png_chunk(b"IEND", b"")


def ensure_icons() -> None:
    icon_64 = make_png_icon(64)
    icon_256 = make_png_icon(256)
    targets = [
        (PKG_DIR / "ICON.PNG", icon_64),
        (PKG_DIR / "ICON_256.PNG", icon_256),
        (PKG_DIR / "app" / "ui" / "images" / "icon_64.png", icon_64),
        (PKG_DIR / "app" / "ui" / "images" / "icon_256.png", icon_256),
    ]
    for path, content in targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def normalize_lf(data: bytes) -> bytes:
    return data.replace(b"\r\n", b"\n")


def add_bytes_to_tar(tf: tarfile.TarFile, arcname: str, data: bytes, mode: int = 0o644) -> None:
    info = tarfile.TarInfo(name=arcname)
    info.size = len(data)
    info.mode = mode
    info.uid = 0
    info.gid = 0
    info.uname = "root"
    info.gname = "root"
    tf.addfile(info, io.BytesIO(data))


def build_app_tgz() -> bytes:
    app_dir = PKG_DIR / "app"
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for path in sorted(app_dir.rglob("*")):
            if path.is_dir() or "__pycache__" in path.parts or path.suffix.lower() == ".pyc":
                continue
            rel = path.relative_to(app_dir).as_posix()
            data = path.read_bytes()
            is_text = path.suffix.lower() in (".py", ".sh", ".html", ".js", ".css", ".json") or path.name == "config"
            if is_text:
                data = normalize_lf(data)
            mode = 0o755 if path.suffix.lower() in (".py", ".sh") else 0o644
            add_bytes_to_tar(tf, rel, data, mode=mode)
    return buf.getvalue()


def parse_version(manifest_text: str) -> str:
    m = re.search(r"^\s*version\s*=\s*(.+)$", manifest_text, re.MULTILINE)
    return m.group(1).strip() if m else "1.0.0"


def build_fpk() -> Path:
    ensure_icons()
    DIST_DIR.mkdir(parents=True, exist_ok=True)

    app_tgz_bytes = build_app_tgz()
    md5_hex = hashlib.md5(app_tgz_bytes).hexdigest()

    manifest_raw = normalize_lf((PKG_DIR / "manifest").read_bytes()).decode("utf-8")
    version = parse_version(manifest_raw)
    if re.search(r"^\s*checksum\s*=", manifest_raw, re.MULTILINE):
        manifest_final = re.sub(r"^\s*checksum\s*=.*$", f"checksum              = {md5_hex}", manifest_raw, flags=re.MULTILINE)
    else:
        if not manifest_raw.endswith("\n"):
            manifest_raw += "\n"
        manifest_final = f"{manifest_raw}checksum              = {md5_hex}\n"

    out_fpk = DIST_DIR / f"fnos-vod-fast-{version}.fpk"
    with tarfile.open(out_fpk, mode="w:gz") as tf:
        add_bytes_to_tar(tf, "app.tgz", app_tgz_bytes, mode=0o644)
        add_bytes_to_tar(tf, "manifest", manifest_final.encode("utf-8"), mode=0o644)
        add_bytes_to_tar(tf, "ICON.PNG", (PKG_DIR / "ICON.PNG").read_bytes(), mode=0o644)
        add_bytes_to_tar(tf, "ICON_256.PNG", (PKG_DIR / "ICON_256.PNG").read_bytes(), mode=0o644)

        for sub in ("cmd", "config", "wizard"):
            sub_dir = PKG_DIR / sub
            if not sub_dir.is_dir():
                continue
            for path in sorted(sub_dir.rglob("*")):
                if path.is_dir():
                    continue
                rel = path.relative_to(PKG_DIR).as_posix()
                data = normalize_lf(path.read_bytes())
                mode = 0o755 if sub == "cmd" else 0o644
                add_bytes_to_tar(tf, rel, data, mode=mode)

    print(f"Built FPK: {out_fpk} ({out_fpk.stat().st_size} bytes)")
    print(f"app.tgz MD5 checksum: {md5_hex}")
    return out_fpk


if __name__ == "__main__":
    build_fpk()
