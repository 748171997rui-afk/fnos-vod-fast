#!/usr/bin/env python3
"""
Automated unit & integration tests for fnos-vod-fast:
1. H.264 1920x1080 SPS decoding (with crop) + fake PNG-header MPEG-TS penetration
2. HLS strong-evidence ad removal (CUE, PATH, FINGERPRINT, FOREIGN, safety fuse, AES-128 implicit IV fix)
3. SharedSegmentStream concurrent producer-consumer handoff
4. SQLite Bayesian score & tiered circuit breaker
5. End-to-end HTTP server + /api/tvbox.json + /proxy/m3u8 + /proxy/seg
"""

import json
import os
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from urllib.request import Request, urlopen

SERVER_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fnos-vod-fast", "app", "server")
sys.path.insert(0, SERVER_DIR)

from db import Store  # noqa: E402
from discoverer import extract_candidate_urls_from_zoo_html, extract_cms_sources_from_config  # noqa: E402
from disk_cache import DiskLRUCache  # noqa: E402
from hls_filter import filter_playlist  # noqa: E402
from server import AppContext, make_handler  # noqa: E402
from sps_parser import parse_h264_sps, parse_segment_quality, parse_ts  # noqa: E402
from warm_cache import SharedSegmentStream, WARM_CACHE  # noqa: E402


# Standard H.264 High Profile 1920x1080 SPS NAL body (without leading 0x67 header byte)
# profile_idc=100(0x64), constraint=0, level=40(0x28), pic_width_in_mbs_minus1=119 (1920),
# pic_height_in_map_units_minus1=67 (1088), crop_bottom=4 -> 1088 - 8 = 1080
H264_1080P_SPS_NAL = bytes.fromhex("67640028acd940780227e5c044000003000400000300f03c60c658")


def _wrap_in_ts_with_png_header(annex_b: bytes) -> bytes:
    """Simulate a disguised PNG-header MPEG-TS segment containing video PES."""
    png_fake = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
    pes = b"\x00\x00\x01\xe0\x00\x00\x80\x00\x00" + annex_b
    packets = bytearray(png_fake)
    pid = 0x0100
    offset = 0
    first = True
    # Emit at least 4 TS packets so 3-packet sync detection succeeds
    for _ in range(4):
        chunk = pes[offset : offset + 184]
        offset += len(chunk)
        if len(chunk) < 184:
            chunk = chunk + b"\xff" * (184 - len(chunk))
        b1 = (0x40 if first else 0x00) | ((pid >> 8) & 0x1F)
        b2 = pid & 0xFF
        packets.extend(bytes([0x47, b1, b2, 0x10]) + chunk)
        first = False
    return bytes(packets)


class TestVodFast(unittest.TestCase):
    def test_h264_sps_1080p_and_ts_png_penetration(self):
        q = parse_h264_sps(H264_1080P_SPS_NAL[1:])
        self.assertEqual((q.width, q.height), (1920, 1080))
        self.assertEqual(q.tier, "1080P")
        self.assertTrue(q.is_1080p)

        ts_bytes = _wrap_in_ts_with_png_header(b"\x00\x00\x00\x01" + H264_1080P_SPS_NAL)
        q_ts = parse_ts(ts_bytes)
        self.assertEqual((q_ts.width, q_ts.height), (1920, 1080))
        self.assertEqual(parse_segment_quality(ts_bytes).tier, "1080P")

    def test_hls_ad_filter_path_and_aes_iv_fix(self):
        lines = [
            "#EXTM3U",
            "#EXT-X-VERSION:3",
            "#EXT-X-MEDIA-SEQUENCE:10",
            '#EXT-X-KEY:METHOD=AES-128,URI="key.key"',
        ]
        # 20 normal segments + 2 ad segments in the middle
        for i in range(10):
            lines.append("#EXTINF:5.0,")
            lines.append(f"seg_{i}.ts")
        lines.append("#EXT-X-DISCONTINUITY")
        lines.append("#EXTINF:6.0,")
        lines.append("https://ad.example.com/video/adjump/ad1.ts")
        lines.append("#EXTINF:6.0,")
        lines.append("https://ad.example.com/video/adjump/ad2.ts")
        lines.append("#EXT-X-DISCONTINUITY")
        for i in range(10, 20):
            lines.append("#EXTINF:5.0,")
            lines.append(f"seg_{i}.ts")
        lines.append("#EXT-X-ENDLIST")

        res = filter_playlist(
            "\n".join(lines),
            base_url="https://cdn.example.com/hls/index.m3u8",
            source_key="bfzy",
            enable_filter=True,
            first_seg_override_url="http://127.0.0.1:18690/proxy/seg?t=abc",
        )
        self.assertTrue(res.modified)
        self.assertEqual(res.removed_segments, 2)
        self.assertIn("PATH", res.evidences)
        self.assertNotIn("adjump", res.text)
        # First segment overridden to warm proxy, subsequent segments stay direct CDN
        self.assertIn("http://127.0.0.1:18690/proxy/seg?t=abc", res.text)
        self.assertIn("https://cdn.example.com/hls/seg_1.ts", res.text)
        # Implicit IV explicitly injected after ad removal (seq 10+12 = 22 = 0x16)
        self.assertIn("IV=0x00000000000000000000000000000016", res.text)

    def test_hls_safety_fuse(self):
        # If >15% of segments are marked as ads, fuse should abort removal
        lines = ["#EXTM3U", "#EXT-X-VERSION:3"]
        for i in range(8):
            lines.append("#EXTINF:5.0,")
            lines.append(f"seg_{i}.ts")
        for i in range(3):
            lines.append("#EXTINF:5.0,")
            lines.append(f"/video/adjump/ad_{i}.ts")
        lines.append("#EXT-X-ENDLIST")
        res = filter_playlist("\n".join(lines), "https://cdn.example.com/index.m3u8")
        self.assertFalse(res.modified)
        self.assertEqual(res.removed_segments, 0)

    def test_shared_segment_stream_handoff(self):
        stream = SharedSegmentStream("https://cdn.example.com/0.ts")
        stream.write(b"HELLO_")

        def _finish():
            time.sleep(0.05)
            stream.write(b"WORLD")
            stream.end()

        t = threading.Thread(target=_finish)
        t.start()
        received = b"".join(stream.iter_chunks())
        t.join()
        self.assertEqual(received, b"HELLO_WORLD")

    def test_store_scoring_and_circuit_breaker(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(tmp)
            store.upsert_source("s1", "测试源1", "https://example.com/api")
            # 3 consecutive failures -> circuit open
            for _ in range(3):
                store.record_probe_result("s1", ok=False, error="timeout")
            s1 = store.get_source("s1")
            self.assertTrue(s1["is_circuit_open"])
            self.assertGreater(s1["cool_remaining_sec"], 1000)

            # Recovery on success
            store.record_probe_result("s1", ok=True, latency_ms=280, tier="1080P", resolution="1920x1080 (1080P)")
            s1 = store.get_source("s1")
            self.assertFalse(s1["is_circuit_open"])
            self.assertEqual(s1["status"], "ready_1080p")

    def test_auto_delete_failed_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(tmp)
            store.upsert_source("dead1", "失效源", "https://dead.example.com/api")
            store.record_probe_result("dead1", ok=False, error="timeout", auto_delete_failed=True)
            self.assertIsNone(store.get_source("dead1"))
            logs = store.recent_logs(5)
            self.assertEqual(logs[0]["status"], "deleted_failed")

    def test_discoverer_parsers(self):
        sample_html = (
            '<a href="https://qist.wyfc.qzz.io/fty.json">fty</a>'
            '<img src="https://img.alicdn.com/a.png"/>'
            '<a href="https://tv.nxog.top/m/111.php?ou=1&amp;b=tv">nx</a>'
            '<a href="https://raw.gitcode.com/18.json">18+</a>'
        )
        urls = extract_candidate_urls_from_zoo_html(sample_html)
        self.assertIn("https://qist.wyfc.qzz.io/fty.json", urls)
        self.assertIn("https://tv.nxog.top/m/111.php?ou=1&b=tv", urls)
        self.assertFalse(any("alicdn" in u for u in urls))

        sample_cfg = """
        // comment
        {
          "urls": [{"name": "子仓", "url": "https://example.com/sub.json"}],
          "sites": [
            {"key": "bfzy", "name": "暴风资源", "type": 1, "api": "https://bfzyapi.com/api.php/provide/vod/?ac=list"},
            {"key": "csp_x", "name": "爬虫", "type": 3, "api": "csp_X"},
            {"key": "bad", "name": "18+福利", "type": 1, "api": "https://18x.example.com/api.php/provide/vod/"}
          ]
        }
        """
        srcs, subs = extract_cms_sources_from_config(sample_cfg)
        self.assertEqual(subs, ["https://example.com/sub.json"])
        self.assertEqual(len(srcs), 1)
        self.assertEqual(srcs[0]["key"], "bfzy")
        self.assertEqual(srcs[0]["api_url"], "https://bfzyapi.com/api.php/provide/vod/")

    def test_http_server_and_warm_proxy(self):
        with tempfile.TemporaryDirectory() as tmp:
            www_dir = os.path.join(os.path.dirname(SERVER_DIR), "www")
            ctx = AppContext(tmp, www_dir)
            ctx.aggregator.stop_scheduler()
            httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(ctx))
            httpd.ctx = ctx  # type: ignore
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                base = f"http://127.0.0.1:{port}"
                # 1. Dashboard & TVBox JSON
                with urlopen(f"{base}/api/dashboard", timeout=3) as r:
                    dash = json.loads(r.read().decode("utf-8"))
                    self.assertIn("urls", dash)
                with urlopen(f"{base}/api/tvbox.json", timeout=3) as r:
                    cfg = json.loads(r.read().decode("utf-8"))
                    self.assertEqual(cfg["sites"][0]["key"], "fnos_fast_agg")

                # 2. Warm M3U8 + Warm Segment Proxy
                m3u8_url = "https://cdn.test/index.m3u8"
                seg0_url = "https://cdn.test/seg0.ts"
                sample_m3u8 = (
                    "#EXTM3U\n#EXT-X-VERSION:3\n"
                    "#EXTINF:5.0,\nseg0.ts\n"
                    "#EXTINF:5.0,\nseg1.ts\n"
                    "#EXT-X-ENDLIST\n"
                ).encode("utf-8")
                WARM_CACHE.put_warmed(m3u8_url, "application/vnd.apple.mpegurl", sample_m3u8, keep_on_read=True)
                WARM_CACHE.put_warmed(seg0_url, "video/mp2t", b"WARM_TS_BYTES", keep_on_read=False)
                tok = WARM_CACHE.register_token(m3u8_url, source_key="test")

                with urlopen(f"{base}/proxy/m3u8/{tok}/index.m3u8", timeout=3) as r:
                    proxied_m3u8 = r.read().decode("utf-8")
                    # LAN client gets v2.0.0 full-segment /proxy/s/<tok>/00000.ts URLs!
                    self.assertIn(f"/proxy/s/{tok}/00000.ts", proxied_m3u8)
                    self.assertIn(f"/proxy/s/{tok}/00001.ts", proxied_m3u8)
                    seg_line = [ln for ln in proxied_m3u8.splitlines() if "/proxy/s/" in ln][0]
                with urlopen(seg_line, timeout=3) as r:
                    self.assertEqual(r.read(), b"WARM_TS_BYTES")
                # Verify HTTP 206 Partial Content Range support on cached segment!
                with urlopen(Request(seg_line, headers={"Range": "bytes=0-3"}), timeout=3) as r:
                    self.assertEqual(r.status, 206)
                    self.assertEqual(r.read(), b"WARM")
                # Verify external Cloudflare Tunnel request keeps direct CDN .ts URLs!
                with urlopen(Request(f"{base}/proxy/m3u8/{tok}/index.m3u8", headers={"CF-RAY": "test123"}), timeout=3) as r:
                    ext_m3u8 = r.read().decode("utf-8")
                    self.assertIn("https://cdn.test/seg0.ts", ext_m3u8)
                    self.assertNotIn("/proxy/s/", ext_m3u8)
                # 3. HEAD request & logs API
                with urlopen(Request(f"{base}/proxy/m3u8/{tok}/index.m3u8", method="HEAD"), timeout=3) as r:
                    self.assertEqual(r.status, 200)
                with urlopen(f"{base}/api/logs", timeout=3) as r:
                    logs_data = json.loads(r.read().decode("utf-8"))
                    self.assertGreaterEqual(len(logs_data["logs"]), 1)
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_disk_lru_cache_atomic(self):
        with tempfile.TemporaryDirectory() as tmp:
            dc = DiskLRUCache(tmp, max_bytes=1024 * 1024)
            p = dc.seg_path("st1", 0)
            self.assertTrue(dc.put_bytes_atomic(p, "st1", b"TS_PAYLOAD_12345"))
            self.assertTrue(dc.has_seg("st1", 0))
            self.assertEqual(dc.get_seg_path("st1", 0), p)
            st = dc.stats()
            self.assertEqual(st["cached_streams"], 1)
            self.assertEqual(st["cached_segments"], 1)
            self.assertGreater(st["used_bytes"], 0)
            dc.clear_all()
            self.assertEqual(dc.stats()["cached_segments"], 0)

    def test_m3u8_server_side_failover(self):
        with tempfile.TemporaryDirectory() as tmp:
            www_dir = os.path.join(os.path.dirname(SERVER_DIR), "www")
            ctx = AppContext(tmp, www_dir)
            ctx.aggregator.stop_scheduler()
            httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(ctx))
            httpd.ctx = ctx  # type: ignore
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                base = f"http://127.0.0.1:{port}"
                dead_primary = "http://127.0.0.1:1/dead_primary.m3u8"
                backup_m3u8_url = "https://backup.cdn.test/index.m3u8"
                backup_seg0_url = "https://backup.cdn.test/bseg0.ts"
                backup_playlist = (
                    "#EXTM3U\n#EXT-X-VERSION:3\n"
                    "#EXTINF:4.0,\nbseg0.ts\n"
                    "#EXT-X-ENDLIST\n"
                ).encode("utf-8")
                WARM_CACHE.put_warmed(backup_m3u8_url, "application/vnd.apple.mpegurl", backup_playlist, keep_on_read=True)
                WARM_CACHE.put_warmed(backup_seg0_url, "video/mp2t", b"BACKUP_OK_BYTES", keep_on_read=False)

                tok = WARM_CACHE.register_token(dead_primary, source_key="dead_src")
                WARM_CACHE.set_backup_urls(tok, [(backup_m3u8_url, "backup_src")])

                # Primary fails -> server transparently fails over to backup_src without 502!
                with urlopen(f"{base}/proxy/m3u8/{tok}/index.m3u8", timeout=5) as r:
                    self.assertEqual(r.status, 200)
                    body = r.read().decode("utf-8")
                    self.assertIn(f"/proxy/s/{tok}/00000.ts", body)
                    seg_line = [ln for ln in body.splitlines() if "/proxy/s/" in ln][0]
                with urlopen(seg_line, timeout=3) as r:
                    self.assertEqual(r.read(), b"BACKUP_OK_BYTES")
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_nightly_idle_disk_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            from disk_cache import LanStreamAccelerator
            accel = LanStreamAccelerator(tmp, max_disk_gb=1.0)
            u0 = "https://nightly.test/s0.ts"
            u1 = "https://nightly.test/s1.ts"
            WARM_CACHE.put_warmed(u0, "video/mp2t", b"NIGHTLY_SEG_0", keep_on_read=True)
            WARM_CACHE.put_warmed(u1, "video/mp2t", b"NIGHTLY_SEG_1", keep_on_read=True)
            dl1, total1 = accel.cache_full_stream_idle("tok_nightly", [u0, u1], [], "aqyzy")
            self.assertEqual((dl1, total1), (2, 2))
            self.assertEqual(accel.disk.stats()["cached_segments"], 2)
            # Second run skips already-cached segments
            dl2, total2 = accel.cache_full_stream_idle("tok_nightly", [u0, u1], [], "aqyzy")
            self.assertEqual((dl2, total2), (0, 2))

    def test_strict_backup_matching_prevents_mismatch(self):
        from aggregator import register_strict_backups

        # 1. Series: 第01集 <-> EP01 matches; missing 第02集 does NOT fall back to 第03集; different title NEVER pairs!
        rl_a = (-3000, -0.9, "A", "", {"key": "srcA"}, "https://a/1.m3u8",
                [("第01集", "https://a/1.m3u8"), ("第02集", "https://a/2.m3u8")],
                ["tok_s_ep1", "tok_s_ep2"], "狂飙")
        rl_b = (-2000, -0.8, "B", "", {"key": "srcB"}, "https://b/pre.m3u8",
                [("先导片", "https://b/pre.m3u8"), ("EP1", "https://b/1.m3u8"), ("第03集", "https://b/3.m3u8")],
                ["tok_b_pre", "tok_b_1", "tok_b_3"], "狂飙")
        rl_wrong_title = (-1000, -0.7, "C", "", {"key": "srcC"}, "https://c/2.m3u8",
                          [("第01集", "https://c/1.m3u8"), ("第02集", "https://c/2.m3u8")],
                          ["tok_c_1", "tok_c_2"], "狂飙第二季")
        register_strict_backups([rl_a, rl_b, rl_wrong_title])

        self.assertEqual(WARM_CACHE.get_backup_urls("tok_s_ep1"), [("https://b/1.m3u8", "srcB")])
        # Ep2 missing in srcB and wrong title in srcC -> MUST remain empty!
        self.assertEqual(WARM_CACHE.get_backup_urls("tok_s_ep2"), [])

        # 2. Single-episode movie: HD中字 <-> 正片 matches, but TC枪版/预告片 is rejected!
        m_a = (-3000, -0.9, "MA", "", {"key": "mA"}, "https://ma/m.m3u8",
               [("HD中字", "https://ma/m.m3u8")], ["tok_m_a"], "封神第一部")
        m_b = (-2000, -0.8, "MB", "", {"key": "mB"}, "https://mb/m.m3u8",
               [("正片", "https://mb/m.m3u8")], ["tok_m_b"], "封神第一部")
        m_tc = (-1500, -0.8, "MC", "", {"key": "mC"}, "https://mc/tc.m3u8",
                [("TC抢先版", "https://mc/tc.m3u8")], ["tok_m_c"], "封神第一部")
        register_strict_backups([m_a, m_b, m_tc])
        self.assertEqual(WARM_CACHE.get_backup_urls("tok_m_a"), [("https://mb/m.m3u8", "mB")])

    def test_history_revival_when_source_deleted(self):
        import aggregator as agg_mod
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(tmp)
            store.upsert_source("alive_src", "存活极速源", "https://alive.test/api.php/provide/vod/")
            store.record_probe_result("alive_src", True, 120, "1080P", "1920x1080", "H.264", speed_kbps=2500.0)
            agg = agg_mod.VodAggregator(store)
            agg.stop_scheduler()

            # History vod_id pointing to an eliminated source 'dead_src_1' on single-site endpoint
            old_vod_id = agg._encode_id("dead_src_1", "999", "咖宝车神之时空守护")
            orig_req = agg_mod._cms_request

            def _fake_cms(api_url, params, headers=None, timeout=3.0):
                if "alive.test" in api_url and params.get("wd") == "咖宝车神之时空守护":
                    return {
                        "list": [{
                            "vod_id": "777",
                            "vod_name": "咖宝车神之时空守护",
                            "vod_pic": "https://alive.test/p.jpg",
                            "vod_play_from": "m3u8",
                            "vod_play_url": "第01集$https://alive.test/ep1.m3u8",
                        }]
                    }
                return None

            agg_mod._cms_request = _fake_cms
            try:
                resp = agg._cms_detail(old_vod_id, "http://192.168.193.39:18690", only_site="dead_src_1")
                self.assertEqual(len(resp["list"]), 1)
                self.assertEqual(resp["list"][0]["vod_id"], old_vod_id)
                self.assertIn("/proxy/m3u8/", resp["list"][0]["vod_play_url"])
                self.assertIn("存活极速源", resp["list"][0]["vod_play_from"])
            finally:
                agg_mod._cms_request = orig_req

    def test_persistent_token_survives_restart_and_deleted_site_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            www_dir = os.path.join(os.path.dirname(SERVER_DIR), "www")
            ctx = AppContext(tmp, www_dir)
            ctx.aggregator.stop_scheduler()
            ctx.store.upsert_source("alive1", "存活源1", "https://alive1.test/api.php/provide/vod/")
            ctx.store.record_probe_result("alive1", True, 100, "1080P", "1920x1080", "H.264", speed_kbps=2000.0)

            # 1. Deleted single-site falls back to healthy pool instead of empty list
            fb = ctx.aggregator._healthy_sources("deleted_old_site")
            self.assertEqual(len(fb), 1)
            self.assertEqual(fb[0]["key"], "alive1")

            # 2. Persist token into SQLite WITHOUT registering it in RAM WARM_CACHE (simulates NAS restart!)
            m3u8_url = "https://persisted.cdn.test/index.m3u8"
            sample_m3u8 = "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:5.0,\nseg0.ts\n#EXT-X-ENDLIST\n".encode("utf-8")
            WARM_CACHE.put_warmed(m3u8_url, "application/vnd.apple.mpegurl", sample_m3u8, keep_on_read=True)
            ctx.store.save_proxy_tokens_batch([("tok_survive_restart_1234", m3u8_url, "alive1", "测试影片", "第01集", 10, [])])

            httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(ctx))
            httpd.ctx = ctx  # type: ignore
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                with urlopen(f"http://127.0.0.1:{port}/proxy/m3u8/tok_survive_restart_1234/index.m3u8", timeout=4) as r:
                    self.assertEqual(r.status, 200)
                    self.assertIn("/proxy/s/tok_survive_restart_1234/00000.ts", r.read().decode("utf-8"))
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_discoverer_libretv_storehouse_and_markdown(self):
        from discoverer import extract_cms_sources_from_config

        # 1. LunaTV / LibreTV api_site dict + storeHouse
        luna_cfg = json.dumps({
            "storeHouse": [{"sourceName": "多仓A", "sourceUrl": "https://repo.test/multi.json"}],
            "api_site": {
                "ffzy": {"name": "非凡资源", "api": "https://api.ffzyapi.com/api.php/provide/vod/"},
                "adult_bad": {"name": "155资源", "api": "https://155api.com/api.php/provide/vod/"},
            },
        })
        srcs, subs = extract_cms_sources_from_config(luna_cfg)
        self.assertEqual(subs, ["https://repo.test/multi.json"])
        self.assertEqual(len(srcs), 1)
        self.assertEqual(srcs[0]["key"], "ffzy")

        # 2. Markdown README table regex extraction
        md = "| 站点 | 接口 |\n| 魔都 | https://www.mdzyapi.com/api.php/provide/vod/ |\n| 1080 | https://api.1080zyku.com/inc/apijson.php |\n"
        srcs2, _ = extract_cms_sources_from_config(md)
        self.assertEqual(len(srcs2), 2)

    def test_v24_demote_only_root_dedup_and_mirror_failover(self):
        import aggregator as agg_mod
        from db import calc_quality_score, extract_root_domain

        self.assertEqual(extract_root_domain("https://cj.ffzyapi.com/api.php/provide/vod/"), "ffzyapi.com")
        self.assertEqual(extract_root_domain("https://api.ffzyapi.com/api.php/provide/vod/"), "ffzyapi.com")

        # Evening-peak weighted stability score: steady evening source beats daytime-only burst
        now = time.time()
        sc_steady = calc_quality_score(10, 0, 200, 10, 0, 0, 0, now, avg_speed_kbps=1200, peak_speed_kbps=1200, stable_days=7.0)
        sc_burst = calc_quality_score(10, 0, 200, 10, 0, 0, 0, now, avg_speed_kbps=1800, peak_speed_kbps=250, stable_days=0.1)
        self.assertGreater(sc_steady, sc_burst)

        with tempfile.TemporaryDirectory() as tmp:
            store = Store(tmp)
            store.upsert_source("ff1", "非凡1", "https://api.ffzyapi.com/api.php/provide/vod/")
            store.upsert_source("ff2", "非凡2", "https://cj.ffzyapi.com/api.php/provide/vod/")
            store.upsert_source("mv1", "明星┃MV", "https://mv.test/api.php/provide/vod/")
            store.record_probe_result("ff1", True, 120, "1080P", "1920x1080", "H.264", speed_kbps=2000.0, is_peak_hour=True)
            store.record_probe_result("ff2", True, 150, "1080P", "1920x1080", "H.264", speed_kbps=1500.0)

            # 1. Demote-only: normal source failure keeps record in DB when auto_delete_failed=False
            store.record_probe_result("ff2", False, 3000, error="slow", auto_delete_failed=False)
            self.assertIsNotNone(store.get_source("ff2"))

            # 2. Pure MV junk site is force-deleted during probe
            agg = agg_mod.VodAggregator(store)
            agg.stop_scheduler()
            agg.probe_single_source(store.get_source("mv1"))
            self.assertIsNone(store.get_source("mv1"))

            # 3. Root-domain dedup: ff1 and ff2 share ffzyapi.com -> only 1 slot in healthy/tvbox
            store.record_probe_result("ff2", True, 150, "1080P", "1920x1080", "H.264", speed_kbps=1500.0)
            healthy = agg._healthy_sources("")
            self.assertEqual(len(healthy), 1)
            self.assertEqual(healthy[0]["key"], "ff1")

            # 4. Same-domain mirror failover: ff1 primary fails -> transparently falls back to ff2 mirror
            orig_req = agg_mod._cms_request

            def _fake_mirror(api_url, params, headers=None, timeout=3.0):
                if "cj.ffzyapi.com" in api_url:
                    return {"list": [{"vod_id": "1", "vod_name": "测试镜"}]}
                return None

            agg_mod._cms_request = _fake_mirror
            try:
                res = agg._cms_request_with_mirrors(store.get_source("ff1"), {"ac": "detail", "pg": 1}, timeout=2.0)
                self.assertIsNotNone(res)
                self.assertEqual(res["list"][0]["vod_name"], "测试镜")
            finally:
                agg_mod._cms_request = orig_req

    def test_title_source_memory_revives_search_and_detail(self):
        import aggregator as agg_mod

        with tempfile.TemporaryDirectory() as tmp:
            store = Store(tmp)
            # Current Top source does NOT have the old kids anime
            store.upsert_source("cur_top", "当前主力", "https://cur.test/api.php/provide/vod/")
            store.record_probe_result("cur_top", True, 100, "1080P", "1920x1080", "H.264", speed_kbps=2500.0)
            # Remember that an older/removed source 'old_anime_src' previously served 机神战队
            store.record_title_sources_batch([
                ("机神战队", "old_anime_src", "机神战队", "老动漫源", "https://old-anime.test/api.php/provide/vod/", "555"),
            ])

            agg = agg_mod.VodAggregator(store)
            agg.stop_scheduler()
            orig_req = agg_mod._cms_request

            def _fake_cms(api_url, params, headers=None, timeout=3.0):
                if "old-anime.test" in api_url:
                    return {
                        "list": [{
                            "vod_id": "555",
                            "vod_name": "机神战队",
                            "vod_pic": "https://old-anime.test/p.jpg",
                            "vod_remarks": "全26集",
                            "vod_play_from": "m3u8",
                            "vod_play_url": "第01集$https://old-anime.test/ep1.m3u8",
                        }]
                    }
                return {"list": []}

            agg_mod._cms_request = _fake_cms
            try:
                # 1. Search revives from remembered original source even though cur_top returned 0 hits!
                sr = agg._cms_search("机神", "")
                self.assertEqual(len(sr["list"]), 1)
                self.assertEqual(sr["list"][0]["vod_name"], "机神战队")

                # 2. Detail revives directly from remembered original source!
                fake_id = agg._encode_id("cur_top", "000", "机神战队")
                det = agg._cms_detail(fake_id, "http://192.168.193.39:18690", "")
                self.assertEqual(len(det["list"]), 1)
                self.assertIn("老动漫源", det["list"][0]["vod_play_from"])
                self.assertIn("/proxy/m3u8/", det["list"][0]["vod_play_url"])
            finally:
                agg_mod._cms_request = orig_req


if __name__ == "__main__":
    unittest.main(verbosity=2)
