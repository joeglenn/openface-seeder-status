# Copyright 2026 Joe Glenn
# SPDX-License-Identifier: Apache-2.0
import io
import json
import os
import struct
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import openface_seeder_status as ofs  # noqa: E402

TS = "2026/12/11 22:52:42 [openface-seeder] "


def cfg(**kw):
    base = dict(container="openface-seeder", bind="127.0.0.1", port=0, title="test", data_dir=None,
                state_dir=tempfile.mkdtemp(), budget=None, api=None, docker_host="unix:///nonexistent",
                network_interval=600)
    base.update(kw)
    return SimpleNamespace(**base)


class ParseSize(unittest.TestCase):
    def test_units(self):
        self.assertEqual(ofs.parse_size("1.74 GB"), 1_740_000_000)
        self.assertEqual(ofs.parse_size("1800GB"), 1_800_000_000_000)
        self.assertEqual(ofs.parse_size("2TB"), 2 * 10**12)
        self.assertEqual(ofs.parse_size("1 GiB"), 2**30)
        self.assertEqual(ofs.parse_size("357 B"), 357)
        self.assertEqual(ofs.parse_size("557.5 KB"), 557_500)
        self.assertIsNone(ofs.parse_size("lots"))


class ArchiveKey(unittest.TestCase):
    def test_forms(self):
        self.assertEqual(ofs.archive_key("HuggingFaceFW/fineweb-2 [ara_Arab]"), "HuggingFaceFW/fineweb-2 [ara_Arab]")
        self.assertEqual(ofs.archive_key("google/gemma-4-26B-A4B-it (2 slice(s))"), "google/gemma-4-26B-A4B-it")
        self.assertEqual(ofs.archive_key("x/y [fra_Latn-p003-of-003] (5 slice(s))"), "x/y [fra_Latn-p003-of-003]")
        self.assertEqual(ofs.state_key({"repo_id": "x/y", "subset": "s"}), "x/y [s]")
        self.assertEqual(ofs.state_key({"repo_id": "x/y"}), "x/y")


class ParseLine(unittest.TestCase):
    def test_progress(self):
        r = ofs.parse_line(TS + "downloading HuggingFaceFW/fineweb-2 [jpn_Jpan-p002-of-003]: 0.2% "
                                "(558.0 MB / 247.02 GB, 557.5 KB/s, peers=0)")
        self.assertEqual(r["type"], "progress")
        self.assertEqual(r["key"], "HuggingFaceFW/fineweb-2 [jpn_Jpan-p002-of-003]")
        self.assertEqual(r["done"], 558_000_000)
        self.assertEqual(r["total"], 247_020_000_000)
        self.assertEqual(r["rate"], 557_500)
        self.assertEqual(r["peers"], 0)

    def test_seeding(self):
        r = ofs.parse_line(TS + "verified & seeding thinkingmachines/Inkling-2-Mini (2 slice(s)) "
                                "(665.6 MB, 100% verified, peers=12)")
        self.assertEqual((r["type"], r["key"], r["total"], r["peers"]),
                         ("seeding", "thinkingmachines/Inkling-2-Mini", 665_600_000, 12))

    def test_heartbeat(self):
        r = ofs.parse_line(TS + "heartbeat synced with https://openface.co (peer=p, full=6, slices=38)")
        self.assertEqual((r["full"], r["slices"]), (6, 38))

    def test_start_has_budget(self):
        r = ofs.parse_line(TS + "starting peer=openface-node-abc budget=1800000000000 bytes "
                                "strategy=endangered-first rebalance=true (>25 -> <3) api=https://openface.co")
        self.assertEqual(r["kind"], "info")
        self.assertEqual(r["budget"], 1_800_000_000_000)

    def test_adopt_full(self):
        r = ofs.parse_line(TS + "adopted FULL HuggingFaceFW/fineweb-2 [ara_Arab] (tier=0 seeders=1) "
                                "-> budget used 106039274466 / 1800000000000 bytes")
        self.assertEqual(r["kind"], "adopt")
        self.assertEqual(r["text"], "adopted FULL HuggingFaceFW/fineweb-2 [ara_Arab] (seeders=1)")

    def test_adopt_slices(self):
        r = ofs.parse_line(TS + "adopted SLICES [s01 s02] (2/35 slices, +123B) of thinkingmachines/Inkling "
                                "-> budget used 1 / 2 bytes")
        self.assertEqual(r["text"], "adopted thinkingmachines/Inkling (2/35 slices)")

    def test_blocked(self):
        r = ofs.parse_line(TS + "failed to adopt slices for thinkingmachines/Inkling: invalid .torrent blob "
                                "for thinkingmachines/Inkling: bencode: string out of bounds")
        self.assertEqual(r["kind"], "error")
        self.assertEqual(r["blocked_key"], "thinkingmachines/Inkling")
        r = ofs.parse_line(TS + "restore p2p warning for mistralai/Big: p2p: load metainfo: bencode: syntax error")
        self.assertEqual(r["blocked_key"], "mistralai/Big")

    def test_noise(self):
        self.assertIsNone(ofs.parse_line("random text"))
        self.assertIsNone(ofs.parse_line(TS + "something new we don't know"))

    def test_time(self):
        self.assertEqual(ofs.log_time(TS), 1797029562.0)


class Sync(unittest.TestCase):
    def test_silence_means_success(self):
        st = ofs.SyncTracker(300)
        st.on_start(0)
        st.on_heartbeat(100)                         # initial sync done -> ticker starts at 100
        self.assertEqual(st.status(100 + 3600), (100 + 11 * 300, 0))

    def test_failures_and_recovery(self):
        st = ofs.SyncTracker(300)
        st.on_start(0)
        st.on_heartbeat(100)
        for k in (4, 5, 6):
            st.on_failure(100 + k * 300 + 30)
        self.assertEqual(st.status(100 + 6 * 300 + 120), (100 + 3 * 300, 3))
        self.assertEqual(st.status(100 + 7 * 300 + 120), (100 + 7 * 300, 0))

    def test_initial_failure(self):
        st = ofs.SyncTracker(300)
        st.on_start(0)
        st.on_failure(40, initial=True)
        self.assertEqual(st.status(100), (None, 1))
        self.assertEqual(st.status(40 + 300 + 100), (40 + 300, 0))

    def test_rotated_logs_anchor_on_failure(self):
        st = ofs.SyncTracker(300)
        st.on_failure(1030)                           # slot began at 1000
        st.on_failure(1330)
        self.assertEqual(st.status(1300 + 120), (None, 2))
        self.assertEqual(st.status(1600 + 120), (1600, 0))

    def test_no_information(self):
        st = ofs.SyncTracker(300)
        self.assertEqual(st.status(1000), (None, 0))
        st.on_heartbeat(500)
        self.assertEqual(st.status(1000), (500, 0))

    def test_collector_wiring(self):
        d = tempfile.mkdtemp()
        c = ofs.Collector(cfg(data_dir=d))
        base = int(time.time()) - 3600
        def ln(t, m):
            return time.strftime("%Y/%m/%d %H:%M:%S", time.gmtime(t)) + " [openface-seeder] " + m
        c.apply(ofs.parse_line(ln(base, "starting peer=p budget=1000 bytes strategy=x")))
        c.apply(ofs.parse_line(ln(base + 60, "heartbeat synced with x (peer=p, full=1, slices=2)")))
        for k in range(1, 12):
            c.apply(ofs.parse_line(ln(base + 60 + k * 300 + 30, "sync error: context deadline exceeded")))
        ct = c.snapshot()["container"]
        self.assertGreaterEqual(ct["sync_failures"], 3)
        self.assertEqual(ct["last_sync"], base + 60)


class LogStream(unittest.TestCase):
    def frame(self, data, stream=1):
        return struct.pack(">BxxxI", stream, len(data)) + data

    def test_multiplexed(self):
        raw = self.frame(b"line one\nline ") + self.frame(b"two\n", 2) + self.frame(b"tail")
        self.assertEqual(list(ofs.iter_log_lines(io.BufferedReader(io.BytesIO(raw)), tty=False)),
                         ["line one", "line two", "tail"])

    def test_tty(self):
        raw = b"a\nb\n"
        self.assertEqual(list(ofs.iter_log_lines(io.BufferedReader(io.BytesIO(raw)), tty=True)), ["a", "b"])


class Snapshot(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        items = [
            {"repo_id": "a/big", "repo_type": "dataset", "subset": "x", "size_bytes": 200_000_000_000, "full": True},
            {"repo_id": "b/model", "repo_type": "model", "size_bytes": 1_000_000_000, "slices": ["s00", "s02"]},
            {"repo_id": "c/broken", "repo_type": "model", "size_bytes": 5_000_000_000, "slices": ["s01"]},
            {"repo_id": "d/waiting", "repo_type": "model", "size_bytes": 2_000_000_000, "full": True},
        ]
        with open(os.path.join(self.dir, "seeder_state.json"), "w") as f:
            json.dump(items, f)
        self.c = ofs.Collector(cfg(data_dir=self.dir))

    def test_states(self):
        now = time.strftime("%Y/%m/%d %H:%M:%S", time.gmtime())
        lines = [
            f"{now} [openface-seeder] starting peer=p budget=1800000000000 bytes strategy=x",
            f"{now} [openface-seeder] downloading a/big [x]: 1.0% (2.00 GB / 200.00 GB, 1.00 MB/s, peers=3)",
            f"{now} [openface-seeder] verified & seeding b/model (2 slice(s)) (1.00 GB, 100% verified, peers=9)",
            f"{now} [openface-seeder] restore p2p warning for c/broken: p2p: load metainfo: bencode: bad",
        ]
        for ln in lines:
            self.c.apply(ofs.parse_line(ln))
        s = self.c.snapshot()
        by = {a["key"]: a for a in s["archives"]}
        self.assertEqual(by["a/big [x]"]["state"], "downloading")
        self.assertEqual(by["a/big [x]"]["done"], 2_000_000_000)
        self.assertEqual(by["b/model"]["state"], "seeding")
        self.assertEqual(by["c/broken"]["state"], "blocked")
        self.assertEqual(by["d/waiting"]["state"], "queued")
        self.assertEqual(s["budget"], 1_800_000_000_000)
        self.assertEqual(s["committed"], 208_000_000_000)
        self.assertEqual(s["title"], "test")
        self.assertEqual(s["events"][0]["kind"], "error")       # newest first

    def test_stale_progress_is_idle(self):
        old = "2020/01/01 00:00:00 [openface-seeder] "
        self.c.apply(ofs.parse_line(old + "downloading a/big [x]: 1.0% (2.00 GB / 200.00 GB, 0 B/s, peers=0)"))
        by = {a["key"]: a for a in self.c.snapshot()["archives"]}
        self.assertEqual(by["a/big [x]"]["state"], "idle")

    def test_budget_override(self):
        c = ofs.Collector(cfg(data_dir=self.dir, budget="2TB"))
        self.assertEqual(c.snapshot()["budget"], 2 * 10**12)

    def test_traffic_counter_reset(self):
        self.c._record_traffic(1000, 100, 0.0, None)
        self.c._record_traffic(5000, 300, 10.0, (0.0, 1000, 100))
        self.c._record_traffic(200, 50, 20.0, None)            # container recreated
        self.assertEqual(self.c.net["total_rx"], 5200)
        self.assertEqual(self.c.net["total_tx"], 350)
        self.assertGreater(self.c.net["rx_rate"], 0)

    def test_history_roundtrip(self):
        self.c._record_traffic(1000, 100, 1.0, None)
        self.c._save_hist()
        c2 = ofs.Collector(cfg(data_dir=self.dir, state_dir=self.c.cfg.state_dir))
        self.assertEqual(c2.hist["points"], self.c.hist["points"])


class Http(unittest.TestCase):
    def test_routes(self):
        import threading
        import urllib.error
        import urllib.request
        d = tempfile.mkdtemp()
        with open(os.path.join(d, "seeder_state.json"), "w") as f:
            f.write("[]")
        c = ofs.Collector(cfg(data_dir=d))
        srv = ofs.ThreadingHTTPServer(("127.0.0.1", 0), ofs.make_handler(c))
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        try:
            with urllib.request.urlopen(base + "/") as r:
                self.assertIn(b"<html", r.read())
            with urllib.request.urlopen(base + "/api/status") as r:
                self.assertEqual(json.loads(r.read())["title"], "test")
            with urllib.request.urlopen(base + "/fonts/Geist.woff2") as r:
                self.assertEqual(r.status, 200)
            for bad in ("/../openface_seeder_status.py", "/%2e%2e/openface_seeder_status.py", "/nope"):
                with self.assertRaises(urllib.error.HTTPError) as e:
                    urllib.request.urlopen(base + bad)
                self.assertEqual(e.exception.code, 404)
                e.exception.close()
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
