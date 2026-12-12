#!/usr/bin/env python3
# Copyright 2026 Joe Glenn
# SPDX-License-Identifier: Apache-2.0
"""openface-seeder-status: a live, read-only status page for an OpenFace seeder node.

Single file, Python standard library only. It talks to the Docker Engine API
(unix socket or tcp://) with GET requests only, reads the seeder's
seeder_state.json, and polls the public openface.co catalog API.
"""
import argparse
import http.client
import json
import os
import re
import socket
import struct
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

__version__ = "1.0.1"

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(HERE, "static")
SMALL_BYTES = 50_000_000          # archives below this are summarised, not polled
HISTORY_POINTS = 7 * 24 * 60      # one point per minute, 7 days

# --------------------------------------------------------------------------
# Log parsing (pure functions, unit tested)
# --------------------------------------------------------------------------

# The seeder prints sizes with decimal units (1 GB = 10^9 B).
_UNITS = {"B": 1, "KB": 10**3, "MB": 10**6, "GB": 10**9, "TB": 10**12, "PB": 10**15,
          "KIB": 2**10, "MIB": 2**20, "GIB": 2**30, "TIB": 2**40}


def parse_size(text):
    """'1.74 GB' / '1800GB' / '2TiB' -> bytes (int). Returns None if unparseable."""
    m = re.fullmatch(r"\s*([\d.]+)\s*([KMGTP]?I?B)\s*", str(text).upper())
    if not m:
        return None
    return int(float(m.group(1)) * _UNITS[m.group(2)])


def log_time(line):
    m = re.match(r"(\d{4})/(\d\d)/(\d\d) (\d\d):(\d\d):(\d\d)", line)
    if not m:
        return time.time()
    return datetime(*map(int, m.groups()), tzinfo=timezone.utc).timestamp()


_LABEL = re.compile(r"^(\S+?)(?: \[([^\]]+)\])?(?: \((\d+) slice\(s\)\))?$")


def archive_key(label):
    """'org/repo [subset] (2 slice(s))' -> 'org/repo [subset]'."""
    label = label.strip()
    m = _LABEL.match(label)
    if not m:
        return label
    return m.group(1) + (f" [{m.group(2)}]" if m.group(2) else "")


def state_key(item):
    return item["repo_id"] + (f" [{item['subset']}]" if item.get("subset") else "")


_RE_DL = re.compile(r"downloading (.+?): ([\d.]+)% \((.+?) / (.+?), (.+?)/s, peers=(\d+)\)")
_RE_SEED = re.compile(r"verified & seeding (.+) \((.+?), 100% verified, peers=(\d+)\)$")
_RE_HB = re.compile(r"heartbeat synced .*?full=(\d+), slices=(\d+)")
_RE_START = re.compile(r"starting peer=(\S+) budget=(\d+) bytes")
_RE_BLOCK = re.compile(r"(?:failed to adopt (?:slices for )?|p2p warning for )(.+?): (.+)")
_EVENTS = [
    ("adopt", re.compile(r"^(adopted|promoted) ")),
    ("rebalance", re.compile(r"^rebalanced: ")),
    ("error", re.compile(r"^(failed to adopt|sync error|initial sync warning|embedded p2p warning|restore p2p warning|discarding corrupted)")),
    ("info", re.compile(r"^(starting peer=|failover: |shutting down)")),
]


def parse_line(line):
    """Turn one seeder log line into a structured record, or None."""
    if "[openface-seeder] " not in line:
        return None
    t = log_time(line)
    msg = line.split("[openface-seeder] ", 1)[1].strip()
    m = _RE_DL.search(msg)
    if m:
        return {"type": "progress", "t": t, "key": archive_key(m.group(1)), "pct": float(m.group(2)),
                "done": parse_size(m.group(3)), "total": parse_size(m.group(4)),
                "rate": parse_size(m.group(5)) or 0, "peers": int(m.group(6))}
    m = _RE_SEED.search(msg)
    if m:
        return {"type": "seeding", "t": t, "key": archive_key(m.group(1)), "label": m.group(1),
                "total": parse_size(m.group(2)), "peers": int(m.group(3))}
    m = _RE_HB.search(msg)
    if m:
        return {"type": "heartbeat", "t": t, "full": int(m.group(1)), "slices": int(m.group(2))}
    rec = None
    m = _RE_START.search(msg)
    if m:
        rec = {"peer": m.group(1), "budget": int(m.group(2))}
    for kind, rx in _EVENTS:
        if rx.search(msg):
            text = re.sub(r" -> (simulated )?budget used .*", "", msg)
            text = re.sub(r"\(tier=\d+ ", "(", text)
            text = re.sub(r"SLICES \[[^\]]*\] \((\d+/\d+) slices, \+\d+B\) of (.+)", r"\2 (\1 slices)", text)
            out = {"type": "event", "t": t, "kind": kind, "text": text[:240]}
            b = _RE_BLOCK.search(msg)
            if b:
                out["blocked_key"] = archive_key(b.group(1))
                out["blocked_reason"] = b.group(2)[:200]
            if rec:
                out.update(rec)
            if msg.startswith(("sync error", "initial sync warning")):
                out["sync_failed"] = True
            return out
    return None


class SyncTracker:
    """Estimate when the seeder last checked in with openface.co.

    The seeder runs one sync immediately at start, then one per poll interval on
    a fixed ticker. A successful heartbeat is only logged when what the node holds
    changes, so silence normally means success; only failures are always logged.
    We anchor the ticker grid on the end of the initial sync and treat every
    grid slot without a logged failure as a successful check-in.
    """

    GRACE = 90       # seconds after a slot before we assume it finished

    def __init__(self, interval=300):
        self.interval = interval
        self.reset()

    def reset(self):
        self.anchor = None          # time the ticker started (end of initial sync)
        self.pending_start = False  # saw "starting", waiting for the initial sync to end
        self.failed = set()         # grid slot numbers whose sync failed
        self.initial_failed = False
        self.fallback = None        # last logged heartbeat, if we never found an anchor

    def on_start(self, t):
        self.reset()
        self.pending_start = True

    def on_heartbeat(self, t):
        if self.pending_start:
            self.anchor, self.pending_start = t, False
        elif self.anchor is None:
            self.fallback = max(self.fallback or 0, t)

    def on_failure(self, t, initial=False):
        if self.pending_start or initial:
            self.anchor, self.pending_start, self.initial_failed = t, False, True
            return
        if self.anchor is None:
            # Logs rotated past the start line: a failed sync is logged when its
            # 30 s HTTP timeout fires, so the slot began ~30 s earlier.
            self.anchor, self.initial_failed = t - 30, True
            return
        k = round((t - self.anchor) / self.interval)
        if k >= 1:
            self.failed.add(k)

    def status(self, now):
        """-> (last_ok_time or None, consecutive_failures)."""
        if self.anchor is None:
            return self.fallback, 0
        k = max(0, int((now - self.GRACE - self.anchor) // self.interval))
        streak = 0
        while k >= 1 and k in self.failed:
            streak += 1
            k -= 1
        if k >= 1:
            return self.anchor + k * self.interval, streak
        if self.initial_failed:              # slot 0 (the initial sync) failed too
            return None, streak + 1
        return self.anchor, streak


# --------------------------------------------------------------------------
# Docker Engine API client (GET only)
# --------------------------------------------------------------------------

class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=None):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if self.timeout:
            self.sock.settimeout(self.timeout)
        self.sock.connect(self._path)


class Docker:
    def __init__(self, host):
        self.host = host or "unix:///var/run/docker.sock"

    def _conn(self, timeout):
        u = urllib.parse.urlparse(self.host)
        if u.scheme == "unix":
            return _UnixConnection(u.path, timeout=timeout)
        if u.scheme in ("tcp", "http"):
            return http.client.HTTPConnection(u.hostname, u.port or 2375, timeout=timeout)
        raise ValueError(f"unsupported DOCKER_HOST {self.host!r} (use unix:// or tcp://)")

    def get_json(self, path, timeout=15):
        c = self._conn(timeout)
        try:
            c.request("GET", path)
            r = c.getresponse()
            body = r.read()
            if r.status != 200:
                raise RuntimeError(f"docker GET {path}: HTTP {r.status} {body[:200]!r}")
            return json.loads(body)
        finally:
            c.close()

    def stream(self, path):
        """Open a streaming GET; caller reads from the returned response."""
        c = self._conn(None)
        c.request("GET", path)
        r = c.getresponse()
        if r.status != 200:
            body = r.read()
            c.close()
            raise RuntimeError(f"docker GET {path}: HTTP {r.status} {body[:200]!r}")
        return c, r


def iter_log_lines(resp, tty):
    """Yield decoded lines from a /logs stream (multiplexed unless the container has a TTY)."""
    buf = b""
    while True:
        if tty:
            chunk = resp.read1(65536) if hasattr(resp, "read1") else resp.read(4096)
        else:
            hdr = resp.read(8)
            if len(hdr) < 8:
                break
            size = struct.unpack(">I", hdr[4:8])[0]
            chunk = resp.read(size)
        if not chunk:
            break
        buf += chunk
        *lines, buf = buf.split(b"\n")
        for ln in lines:
            yield ln.decode("utf-8", "replace")
    if buf:
        yield buf.decode("utf-8", "replace")


# --------------------------------------------------------------------------
# Collector
# --------------------------------------------------------------------------

class Collector:
    def __init__(self, cfg):
        self.cfg = cfg
        self.docker = Docker(cfg.docker_host)
        self.lock = threading.Lock()
        self.transfers = {}
        self.blocked = {}
        self.events = deque(maxlen=150)
        self.sync = SyncTracker()
        self.container = {}
        self.net = {"rx_rate": 0.0, "tx_rate": 0.0, "total_rx": 0, "total_tx": 0}
        self.disk = {}
        self.network = {"stats": None, "repos": {}, "updated": None}
        self.budget_from_log = None
        self.hist = {"points": [], "off_rx": 0, "off_tx": 0, "last_rx": 0, "last_tx": 0}
        self.hist_file = os.path.join(cfg.state_dir, "history.json")
        self.title = cfg.title
        self._load_hist()

    # -- persistence -----------------------------------------------------
    def _load_hist(self):
        try:
            with open(self.hist_file) as f:
                self.hist.update(json.load(f))
        except (OSError, ValueError):
            pass

    def _save_hist(self):
        os.makedirs(self.cfg.state_dir, exist_ok=True)
        with self.lock:
            data = json.dumps(self.hist)
        tmp = self.hist_file + ".tmp"
        with open(tmp, "w") as f:
            f.write(data)
        os.replace(tmp, self.hist_file)

    # -- log handling ----------------------------------------------------
    def apply(self, rec):
        if not rec:
            return
        with self.lock:
            k = rec.get("key")
            if rec["type"] == "progress":
                tr = self.transfers.setdefault(k, {"rate": rec["rate"]})
                tr["rate"] = 0.75 * tr.get("rate", rec["rate"]) + 0.25 * rec["rate"]
                tr.update(pct=rec["pct"], done=rec["done"], total=rec["total"], peers=rec["peers"],
                          ts=rec["t"], seeding=False)
            elif rec["type"] == "seeding":
                self.transfers[k] = {"pct": 100.0, "done": rec["total"], "total": rec["total"], "rate": 0.0,
                                     "peers": rec["peers"], "ts": rec["t"], "seeding": True}
                if (rec["total"] or 0) >= SMALL_BYTES:
                    self.events.append({"t": rec["t"], "kind": "done", "text": f"Verified & seeding {rec['label']}"})
            elif rec["type"] == "heartbeat":
                self.container.update(hb_full=rec["full"], hb_slices=rec["slices"])
                self.sync.on_heartbeat(rec["t"])
            elif rec["type"] == "event":
                if "blocked_key" in rec:
                    self.blocked[rec["blocked_key"]] = rec["blocked_reason"]
                if "budget" in rec:
                    self.budget_from_log = rec["budget"]
                    self.sync.on_start(rec["t"])
                if rec.get("sync_failed"):
                    self.sync.on_failure(rec["t"], initial=rec["text"].startswith("initial sync"))
                self.events.append({"t": rec["t"], "kind": rec["kind"], "text": rec["text"]})

    def follow_logs(self):
        since = 0
        while True:
            try:
                info = self.docker.get_json(f"/containers/{self.cfg.container}/json")
                tty = bool(info.get("Config", {}).get("Tty"))
                q = f"follow=1&stdout=1&stderr=1&since={since}"
                conn, resp = self.docker.stream(f"/containers/{self.cfg.container}/logs?{q}")
                try:
                    for line in iter_log_lines(resp, tty):
                        self.apply(parse_line(line))
                finally:
                    conn.close()
            except Exception as e:  # container missing / restarting / daemon down
                print(f"[logs] {e}", flush=True)
            since = int(time.time())
            with self.lock:
                for tr in self.transfers.values():
                    tr["rate"] = 0.0
            time.sleep(5)

    # -- container + traffic ----------------------------------------------
    def inspect(self):
        try:
            d = self.docker.get_json(f"/containers/{self.cfg.container}/json")
        except Exception as e:
            return {"status": "missing", "running": False, "error": str(e)[:200]}
        st = d["State"]
        env = dict(e.split("=", 1) for e in d.get("Config", {}).get("Env") or [] if "=" in e)
        args = d.get("Args") or []

        def flag(name):
            for i, a in enumerate(args):
                if a in (f"-{name}", f"--{name}") and i + 1 < len(args):
                    return args[i + 1]
                if a.startswith((f"-{name}=", f"--{name}=")):
                    return a.split("=", 1)[1]
            return None

        data_dest = flag("data-dir") or env.get("OPENFACE_DATA_DIR", "/data")
        mount_src = next((m.get("Source") for m in d.get("Mounts", []) if m.get("Destination") == data_dest), None)
        return {
            "status": st.get("Status"), "running": st.get("Running", False), "started": st.get("StartedAt"),
            "restarts": d.get("RestartCount", 0), "image": d.get("Image", "")[7:19],
            "image_ref": d.get("Config", {}).get("Image"),
            "region": flag("region") or env.get("OPENFACE_REGION", "global"),
            "budget_cfg": flag("budget") or env.get("STORAGE_BUDGET", "500GB"),
            "poll_seconds": int(flag("poll-seconds") or 300),
            "api": flag("api") or env.get("OPENFACE_API", "https://openface.co"),
            "data_source": mount_src,
        }

    def stats_loop(self):
        """Stream container network counters from the Docker stats API."""
        while True:
            try:
                conn, resp = self.docker.stream(f"/containers/{self.cfg.container}/stats?stream=1")
                last = None
                try:
                    while True:
                        line = resp.readline()
                        if not line:
                            break
                        s = json.loads(line)
                        nets = s.get("networks") or {}
                        if not nets:
                            continue
                        rx = sum(n.get("rx_bytes", 0) for n in nets.values())
                        tx = sum(n.get("tx_bytes", 0) for n in nets.values())
                        now = time.time()
                        self._record_traffic(rx, tx, now, last)
                        last = (now, rx, tx)
                finally:
                    conn.close()
            except Exception as e:
                print(f"[stats] {e}", flush=True)
            with self.lock:
                self.net["rx_rate"] = self.net["tx_rate"] = 0.0
            time.sleep(5)

    def _record_traffic(self, rx, tx, now, last):
        with self.lock:
            h = self.hist
            if rx < h["last_rx"] or tx < h["last_tx"]:      # counters reset: container recreated
                h["off_rx"] += h["last_rx"]
                h["off_tx"] += h["last_tx"]
            h["last_rx"], h["last_tx"] = rx, tx
            mrx, mtx = h["off_rx"] + rx, h["off_tx"] + tx
            if last and now - last[0] >= 1 and rx >= last[1] and tx >= last[2]:
                dt = now - last[0]
                a = 0.3
                self.net["rx_rate"] = a * (rx - last[1]) / dt + (1 - a) * self.net["rx_rate"]
                self.net["tx_rate"] = a * (tx - last[2]) / dt + (1 - a) * self.net["tx_rate"]
            self.net.update(total_rx=mrx, total_tx=mtx, container_rx=rx, container_tx=tx)
            pts = h["points"]
            if not pts or now - pts[-1][0] >= 60:
                pts.append([int(now), mrx, mtx, self.disk.get("used", 0)])
                del pts[:-HISTORY_POINTS]

    def data_dir(self):
        if self.cfg.data_dir:
            return self.cfg.data_dir
        if os.path.exists("/data/seeder_state.json"):
            return "/data"
        return self.container.get("data_source")

    def poll_loop(self):
        tick = 0
        while True:
            info = self.inspect()
            with self.lock:
                self.container.update(info)
                if info.get("poll_seconds"):
                    self.sync.interval = info["poll_seconds"]
            dd = self.data_dir()
            try:
                if not dd:
                    raise OSError("data dir unknown")
                s = os.statvfs(dd)
                with self.lock:
                    self.disk = {"path": dd, "ok": True, "total": s.f_blocks * s.f_frsize,
                                 "free": s.f_bavail * s.f_frsize, "used": (s.f_blocks - s.f_bfree) * s.f_frsize}
            except OSError as e:
                with self.lock:
                    self.disk = {"path": dd, "ok": False, "error": str(e)}
            if tick % 12 == 0:
                try:
                    self._save_hist()
                except OSError as e:
                    print(f"[history] {e}", flush=True)
            tick += 1
            time.sleep(5)

    # -- openface.co ---------------------------------------------------------
    def state_items(self):
        dd = self.data_dir()
        try:
            with open(os.path.join(dd, "seeder_state.json")) as f:
                return json.load(f) or []
        except (OSError, ValueError, TypeError):
            return []

    def _api(self):
        return (self.cfg.api or self.container.get("api") or "https://openface.co").rstrip("/")

    def _fetch(self, url):
        req = urllib.request.Request(url, headers={"User-Agent": f"openface-seeder-status/{__version__}"})
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read())

    def network_loop(self):
        time.sleep(3)
        while True:
            api = self._api()
            try:
                st = self._fetch(api + "/api/v1/stats")
                with self.lock:
                    self.network["stats"] = st
            except Exception as e:
                print(f"[network] stats: {e}", flush=True)
            for it in self.state_items():
                if it.get("size_bytes", 0) < SMALL_BYTES:
                    continue
                url = f"{api}/api/v1/repos/{it['repo_type']}/{it['repo_id']}"
                if it.get("subset"):
                    url += "?subset=" + urllib.parse.quote(it["subset"])
                try:
                    d = self._fetch(url)
                    sh = d.get("slice_health") or {}
                    with self.lock:
                        self.network["repos"][state_key(it)] = {
                            "seeders": d.get("seeder_count"), "health": d.get("health"),
                            "leechers": d.get("tracker_leechers"), "full_seeders": sh.get("full_seeders"),
                            "partial_seeders": sh.get("partial_seeders")}
                except Exception:
                    pass
                time.sleep(1)
            with self.lock:
                self.network["updated"] = time.time()
            time.sleep(self.cfg.network_interval)

    # -- snapshot --------------------------------------------------------
    def budget(self):
        if self.cfg.budget:
            return parse_size(self.cfg.budget)
        return self.budget_from_log or parse_size(self.container.get("budget_cfg") or "") or 0

    def snapshot(self):
        items = self.state_items()
        now = time.time()
        budget = self.budget()
        with self.lock:
            archives = []
            for it in items:
                k = state_key(it)
                tr = self.transfers.get(k, {})
                if tr.get("seeding"):
                    state = "seeding"
                elif not tr and k in self.blocked:
                    state = "blocked"
                elif not tr:
                    state = "queued"
                elif now - tr.get("ts", 0) > 90:
                    state = "idle"
                else:
                    state = "downloading"
                archives.append({
                    "key": k, "repo": it.get("repo_id"), "subset": it.get("subset"), "type": it.get("repo_type"),
                    "full": bool(it.get("full")), "slices": len(it.get("slices") or []),
                    "size": it.get("size_bytes", 0), "adopted": it.get("adopted_at"), "state": state,
                    "pct": tr.get("pct", 0.0), "done": tr.get("done") or 0,
                    "total": tr.get("total") or it.get("size_bytes", 0),
                    "rate": tr.get("rate", 0.0) if state == "downloading" else 0.0,
                    "peers": tr.get("peers"), "net": self.network["repos"].get(k),
                    "error": self.blocked.get(k) if state == "blocked" else None,
                })
            last_sync, sync_failures = self.sync.status(now)
            return {
                "version": __version__, "title": self.title, "now": now,
                "container": dict(self.container, name=self.cfg.container, last_sync=last_sync,
                                  sync_failures=sync_failures, sync_interval=self.sync.interval), "net": dict(self.net),
                "disk": dict(self.disk), "budget": budget, "committed": sum(a["size"] for a in archives),
                "archives": archives, "events": list(self.events)[-60:][::-1],
                "network": self.network["stats"], "network_updated": self.network["updated"],
                "history": self.hist["points"][-HISTORY_POINTS:],
            }

    def start(self):
        if not self.title:
            try:
                self.title = self.docker.get_json("/info").get("Name") or socket.gethostname()
            except Exception:
                self.title = socket.gethostname()
        for fn in (self.poll_loop, self.follow_logs, self.stats_loop, self.network_loop):
            threading.Thread(target=fn, daemon=True, name=fn.__name__).start()


# --------------------------------------------------------------------------
# HTTP server
# --------------------------------------------------------------------------

_STATIC_TYPES = {".html": "text/html; charset=utf-8", ".woff2": "font/woff2", ".txt": "text/plain; charset=utf-8",
                 ".svg": "image/svg+xml", ".png": "image/png"}


def make_handler(collector):
    class Handler(BaseHTTPRequestHandler):
        server_version = f"openface-seeder-status/{__version__}"

        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype, cache="no-store"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", cache)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            path = urllib.parse.urlparse(self.path).path
            if path == "/api/status":
                return self._send(200, json.dumps(collector.snapshot()).encode(), "application/json")
            if path == "/healthz":
                return self._send(200, b"ok\n", "text/plain")
            if path in ("/", "/index.html"):
                path = "/index.html"
            name = os.path.normpath(path.lstrip("/"))
            full = os.path.join(STATIC, name)
            if name.startswith("..") or not os.path.isfile(full):
                return self._send(404, b"not found\n", "text/plain")
            with open(full, "rb") as f:
                body = f.read()
            cache = "public, max-age=604800, immutable" if name.endswith(".woff2") else "no-cache"
            self._send(200, body, _STATIC_TYPES.get(os.path.splitext(name)[1], "application/octet-stream"), cache)

        do_HEAD = do_GET

    return Handler


def default_state_dir():
    base = os.environ.get("XDG_STATE_HOME") or os.path.join(os.path.expanduser("~"), ".local", "state")
    return os.path.join(base, "openface-seeder-status")


def parse_args(argv=None):
    env = os.environ.get
    p = argparse.ArgumentParser(description="Live status page for an OpenFace seeder node.")
    p.add_argument("--container", default=env("OFS_CONTAINER", "openface-seeder"), help="seeder container name [OFS_CONTAINER]")
    p.add_argument("--bind", default=env("OFS_BIND", "127.0.0.1"), help="listen address [OFS_BIND, default 127.0.0.1]")
    p.add_argument("--port", type=int, default=int(env("OFS_PORT", "8642")), help="listen port [OFS_PORT, default 8642]")
    p.add_argument("--title", default=env("OFS_TITLE"), help="name shown on the page [OFS_TITLE, default: Docker host name]")
    p.add_argument("--data-dir", default=env("OFS_DATA_DIR"), help="seeder data dir on this machine [OFS_DATA_DIR, default: auto]")
    p.add_argument("--state-dir", default=env("OFS_STATE_DIR", default_state_dir()), help="where traffic history is kept [OFS_STATE_DIR]")
    p.add_argument("--budget", default=env("OFS_BUDGET"), help="override storage budget, e.g. 2TB [OFS_BUDGET, default: from seeder]")
    p.add_argument("--api", default=env("OFS_API"), help="OpenFace API URL [OFS_API, default: seeder's OPENFACE_API]")
    p.add_argument("--docker-host", default=env("DOCKER_HOST"), help="Docker endpoint [DOCKER_HOST, default unix:///var/run/docker.sock]")
    p.add_argument("--network-interval", type=int, default=int(env("OFS_NETWORK_INTERVAL", "600")), help="seconds between openface.co polls [OFS_NETWORK_INTERVAL]")
    p.add_argument("--version", action="version", version=__version__)
    return p.parse_args(argv)


def main(argv=None):
    cfg = parse_args(argv)
    collector = Collector(cfg)
    collector.start()
    srv = ThreadingHTTPServer((cfg.bind, cfg.port), make_handler(collector))
    print(f"openface-seeder-status {__version__}: http://{cfg.bind}:{cfg.port}/ (container '{cfg.container}')", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        try:
            collector._save_hist()
        except OSError:
            pass


if __name__ == "__main__":
    main()
