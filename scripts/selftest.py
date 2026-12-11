#!/usr/bin/env python3
"""
tsstore acceptance self-test (stdlib only).

Exercises every requirement of the task specification:

  * atomic per-order batch writes with 1..64B UTF-8 metric names,
    non-negative ms timestamps, positive integer versions, signed-64 values
  * closed-interval erasure with earlier-sequence-only clearing
  * monotonic sequence numbers and volume accounting
  * order idempotency, 409 parameter/version conflicts with atomic rollback,
    422 validation/out-of-range errors, 404 unknown snapshots
  * open/close snapshots and MVCC-stable sorted streaming reads
  * aligned positive-integer-step bucket aggregation (count/min/max/exact sum)
  * the full 160k / 120k x5 / erase 40k..160k / rewrite 100k..110k scenario
    with 10 MiB (snapshot open) and 3 MiB (closed) volume ceilings and a
    64 MiB resident-memory ceiling
  * crash recovery: torn WAL tail, kill during interleaved orders, kill
    during compaction, repeated restart, confirmed-item preservation and
    residual cleanup

Modes:
  python3 scripts/selftest.py                         # spawn ./bin/tsstore, full
  python3 scripts/selftest.py --base-url http://127.0.0.1:8080
                                                      # test a Docker Compose service
  python3 scripts/selftest.py --output-dir DIR        # per-case outputs + report
  python3 scripts/selftest.py --only big               # run one suite

The default output directory is a private mktemp-style directory under /tmp
(solo-check.XXXXXXXX) which is removed on success unless --keep is given.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

MI = 1024 * 1024
OPEN_LIMIT = 10 * MI
CLOSED_LIMIT = 3 * MI
RSS_LIMIT = 64 * MI

ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# HTTP client
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, base: str, timeout: float = 120.0):
        self.base = base.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, body=None, raw: bytes | None = None,
                headers: dict | None = None, timeout: float | None = None):
        url = self.base + path
        data = None
        hdrs = {"Accept": "application/json"}
        if raw is not None:
            data = raw
            hdrs["Content-Type"] = "application/json"
        elif body is not None:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                text = resp.read().decode("utf-8", "replace")
                status = resp.status
        except urllib.error.HTTPError as e:
            text = e.read().decode("utf-8", "replace")
            status = e.code
        except (urllib.error.URLError, ConnectionError, OSError) as e:
            return 0, None, f"connection error: {e}", {}
        obj = None
        try:
            obj = json.loads(text)
        except (ValueError, TypeError):
            pass
        return status, obj, text, {}

    def get(self, path, **kw):
        return self.request("GET", path, **kw)

    def post(self, path, body=None, **kw):
        return self.request("POST", path, body=body, **kw)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_health(client: Client, timeout: float = 40.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, obj, _, _ = client.get("/health", timeout=3)
        if st == 200 and isinstance(obj, dict) and obj.get("ok"):
            return True
        time.sleep(0.25)
    return False


# ---------------------------------------------------------------------------
# Process supervision
# ---------------------------------------------------------------------------

class ServerProc:
    def __init__(self, out: Path, name: str, binary: Path, extra_env: dict | None = None):
        self.name = name
        self.dir = out / "servers" / name
        self.data = self.dir / "data"
        self.data.mkdir(parents=True, exist_ok=True)
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.client = Client(self.base)
        self.log_path = self.dir / "server.log"
        self.log = open(self.log_path, "ab")
        env = os.environ.copy()
        env["GOMEMLIMIT"] = "48MiB"
        env["TSSTORE_DATA_DIR"] = str(self.data)
        if extra_env:
            env.update(extra_env)
        self.env = env
        self.binary = binary
        self.p = subprocess.Popen(
            [str(binary), "--data-dir", str(self.data), "--port", str(self.port)],
            stdout=self.log, stderr=subprocess.STDOUT, env=env,
            start_new_session=True, cwd=str(ROOT),
        )

    def wait(self) -> bool:
        return wait_health(self.client)

    def kill(self, sig=signal.SIGKILL):
        if self.p.poll() is None:
            try:
                os.killpg(os.getpgid(self.p.pid), sig)
            except (ProcessLookupError, PermissionError):
                try:
                    self.p.send_signal(sig)
                except Exception:
                    pass
            try:
                self.p.wait(timeout=10)
            except Exception:
                try:
                    self.p.kill()
                except Exception:
                    pass
        try:
            self.log.close()
        except Exception:
            pass

    def restart(self, log_name: str = "server-restart.log") -> bool:
        self.kill()
        self.log = open(self.dir / log_name, "ab")
        self.p = subprocess.Popen(
            [str(self.binary), "--data-dir", str(self.data), "--port", str(self.port)],
            stdout=self.log, stderr=subprocess.STDOUT, env=self.env,
            start_new_session=True, cwd=str(ROOT),
        )
        return self.wait()

    def cleanup(self):
        self.kill()

    def dir_size(self) -> int:
        total = 0
        for p in self.data.rglob("*"):
            try:
                if p.is_file():
                    total += p.stat().st_size
            except OSError:
                pass
        return total


# ---------------------------------------------------------------------------
# Case recording
# ---------------------------------------------------------------------------

class Case:
    def __init__(self, suite: str, name: str):
        self.suite = suite
        self.name = name
        self.checks: list[dict] = []
        self.error: str | None = None
        self.metrics: dict = {}
        self.skipped = False
        self.skip_reason = ""

    def skip(self, reason: str):
        self.skipped = True
        self.skip_reason = reason

    def check(self, cond: bool, label: str, detail: str = ""):
        self.checks.append({"ok": bool(cond), "label": label, "detail": str(detail)[:500]})
        if not cond:
            raise AssertionError(f"{label} {detail}")

    def soft(self, cond: bool, label: str, detail: str = ""):
        self.checks.append({"ok": bool(cond), "label": label, "detail": str(detail)[:500]})

    def require(self, cond: bool, label: str, detail: str = ""):
        self.check(cond, label, detail)


class Recorder:
    def __init__(self, out: Path):
        self.out = out
        (out / "cases").mkdir(parents=True, exist_ok=True)
        self.cases: list[dict] = []
        self.measurements: dict = {}

    def run(self, suite: str, name: str, fn):
        c = Case(suite, name)
        t0 = time.time()
        try:
            fn(c)
            c.ok = c.skipped or (all(ch["ok"] for ch in c.checks) and c.error is None)
        except Exception as e:
            c.ok = False
            c.error = f"{type(e).__name__}: {e}\n{traceback.format_exc()[-2000:]}"
        c.duration_ms = int((time.time() - t0) * 1000)
        rec = {
            "suite": suite, "name": name, "ok": c.ok, "skipped": c.skipped,
            "skip_reason": c.skip_reason,
            "duration_ms": c.duration_ms, "checks": c.checks,
            "error": c.error, "metrics": c.metrics,
        }
        self.cases.append(rec)
        with open(self.out / "cases" / f"{suite}__{name}.json", "w", encoding="utf-8") as f:
            json.dump(rec, f, ensure_ascii=False, indent=2)
        if c.skipped:
            flag = "SKIP"
        else:
            flag = "PASS" if c.ok else "FAIL"
        print(f"[{flag}] {suite}/{name} ({c.duration_ms}ms, {len(c.checks)} checks)")
        if not c.ok and c.error:
            print("       " + c.error.splitlines()[0])
        return c, rec

    def write_summary(self, mode: str, base_url: str | None):
        passed = sum(1 for c in self.cases if c["ok"])
        failed = len(self.cases) - passed
        summary = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "mode": mode, "base_url": base_url,
            "total": len(self.cases), "passed": passed, "failed": failed,
            "measurements": self.measurements,
            "cases": [{"suite": c["suite"], "name": c["name"], "ok": c["ok"],
                       "duration_ms": c["duration_ms"]} for c in self.cases],
        }
        with open(self.out / "summary.json", "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
        lines = ["# tsstore 自测报告", "",
                 f"- 生成时间: {summary['generated_at']}",
                 f"- 模式: {mode}" + (f" (`{base_url}`)" if base_url else " (本地拉起二进制)"),
                 f"- 用例: {passed}/{len(self.cases)} 通过", ""]
        if self.measurements:
            lines += ["## 关键资源测量", ""]
            for k, v in self.measurements.items():
                lines.append(f"- `{k}`: {v}")
            lines.append("")
        lines += ["## 逐例结果", "", "| 套件 | 用例 | 结果 | 耗时 ms |", "|---|---|---|---|"]
        for c in self.cases:
            lines.append(f"| {c['suite']} | {c['name']} | {'✅' if c['ok'] else '❌'} | {c['duration_ms']} |")
        failed_cases = [c for c in self.cases if not c["ok"]]
        if failed_cases:
            lines += ["", "## 失败详情", ""]
            for c in failed_cases:
                lines += [f"### {c['suite']}/{c['name']}", "```", c.get("error") or "", "```", ""]
        with open(self.out / "report.md", "w", encoding="utf-8") as f:
            f.write("\n".join(lines))
        return passed, failed


# ---------------------------------------------------------------------------
# Small assertion helpers over the API
# ---------------------------------------------------------------------------

def post_json(c: Client, path: str, body: dict):
    st, obj, txt, _ = c.post(path, body=body)
    return st, obj, txt


def get_json(c: Client, path: str):
    st, obj, txt, _ = c.get(path)
    return st, obj, txt


def points_map(c: Client, metric: str, start: int, end: int, snap: int | None = None,
               ndjson: bool = False):
    path = f"/api/v1/points?metric={metric}&start={start}&end={end}"
    if snap is not None:
        path += f"&snapshot={snap}"
    if ndjson:
        path += "&format=ndjson"
    st, obj, txt, _ = c.get(path)
    if ndjson:
        rows = [json.loads(line) for line in txt.splitlines() if line.strip()]
        return st, rows
    return st, obj


# ---------------------------------------------------------------------------
# Suite 1: contract + validation + conflicts
# ---------------------------------------------------------------------------

def suite_contract(client: Client, tag: str, rec: Recorder):
    def run(c: Case):
        st, h, _ = get_json(client, "/health")
        c.require(st == 200 and h and h.get("ok") is True, "health 200 ok", st)
        st, cat, _ = get_json(client, "/")
        c.require(st == 200 and cat and "endpoints" in cat, "root catalog lists endpoints", st)
        st, stats, _ = get_json(client, "/api/v1/stats")
        c.require(st == 200 and stats and "volume_bytes" in stats and "seq" in stats,
                  "stats exposes seq + volume", st)
        st, seqj, _ = get_json(client, "/api/v1/seq")
        c.require(st == 200 and isinstance(seqj.get("seq"), int), "seq endpoint", seqj)
        st, vol, _ = get_json(client, "/api/v1/volume")
        c.require(st == 200 and "volume_bytes" in vol, "volume endpoint", vol)

        # --- 422 validation -------------------------------------------------
        def expect422(label, body=None, raw=None, path="/api/v1/write"):
            if raw is not None:
                st, obj, txt, _ = client.post(path, raw=raw)
            else:
                st, obj, txt = post_json(client, path, body)
            c.require(st == 422, label + " -> 422", f"status={st} body={txt[:200]}")

        expect422("empty metric name", {"order_id": f"{tag}-v-empty", "points": [
            {"metric": "", "ts": 1, "version": 1, "value": 1}]})
        expect422("metric 65 bytes", {"order_id": f"{tag}-v-long", "points": [
            {"metric": "m" * 65, "ts": 1, "version": 1, "value": 1}]})
        bad_utf8 = (b'{"order_id":"' + tag.encode() + b'-v-utf8","points":[{"metric":"\xff\xfe'
                    b'","ts":1,"version":1,"value":1}]}')
        expect422("invalid UTF-8 body", raw=bad_utf8)
        expect422("negative timestamp", {"order_id": f"{tag}-v-tsneg", "points": [
            {"metric": f"{tag}-m", "ts": -1, "version": 1, "value": 1}]})
        expect422("float timestamp", raw=b'{"order_id":"' + tag.encode() + b'-v-tsf","points":[{"metric":"m","ts":1.5,"version":1,"value":1}]}')
        expect422("timestamp overflow", raw=b'{"order_id":"' + tag.encode() + b'-v-tso","points":[{"metric":"m","ts":9223372036854775808,"version":1,"value":1}]}')
        expect422("version zero", {"order_id": f"{tag}-v-v0", "points": [
            {"metric": "m", "ts": 1, "version": 0, "value": 1}]})
        expect422("version negative", {"order_id": f"{tag}-v-vn", "points": [
            {"metric": "m", "ts": 1, "version": -3, "value": 1}]})
        expect422("float version", raw=b'{"order_id":"' + tag.encode() + b'-v-vf","points":[{"metric":"m","ts":1,"version":1.0,"value":1}]}')
        expect422("value overflow", raw=b'{"order_id":"' + tag.encode() + b'-v-vover","points":[{"metric":"m","ts":1,"version":1,"value":9223372036854775808}]}')
        expect422("value underflow", raw=b'{"order_id":"' + tag.encode() + b'-v-vunder","points":[{"metric":"m","ts":1,"version":1,"value":-9223372036854775809}]}')
        expect422("missing points", {"order_id": f"{tag}-v-nopoints"})
        expect422("empty points array", {"order_id": f"{tag}-v-emptybatch", "points": []})
        expect422("erase start>end", {"order_id": f"{tag}-v-eraseorder", "op": "erase",
                                    "metric": f"{tag}-e", "start": 100, "end": 1})
        expect422("erase negative bound", {"order_id": f"{tag}-v-erasseneg", "op": "erase",
                                          "metric": f"{tag}-e", "start": -1, "end": 1})
        st, b, _ = get_json(client, "/api/v1/buckets?metric=m&step=0")
        c.require(st == 422, "bucket step=0 -> 422", st)
        st, b, _ = get_json(client, "/api/v1/buckets?metric=m")
        c.require(st == 422, "bucket missing step -> 422", st)
        st, b, _ = get_json(client, "/api/v1/snapshots/999999")
        c.require(st == 404, "unknown snapshot -> 404", st)
        st, b, _ = get_json(client, "/api/v1/snapshots/notanid")
        c.require(st == 404, "non-numeric snapshot id -> 404", st)
        st, b, _ = get_json(client, "/no/such/route")
        c.require(st == 404, "unknown route -> 404", st)

        # --- idempotency + 409 ---------------------------------------------
        oid = f"{tag}-idem-1"
        payload = {"order_id": oid, "points": [
            {"metric": f"{tag}-idem", "ts": 10, "version": 1, "value": 100},
            {"metric": f"{tag}-idem", "ts": 11, "version": 1, "value": 101}]}
        st, r1, _ = post_json(client, "/api/v1/orders", payload)
        c.require(st == 200 and r1["committed"] is True and r1["idempotent"] is False,
                  "first order committed", r1)
        seq1 = r1["seq"]
        st, r2, _ = post_json(client, "/api/v1/orders", payload)
        c.require(st == 200 and r2["idempotent"] is True and r2["seq"] == seq1,
                  "same order+params replay is idempotent with same seq", r2)
        st, r3, _ = post_json(client, "/api/v1/orders",
                              {"order_id": oid, "points": [
                                  {"metric": f"{tag}-idem", "ts": 10, "version": 1, "value": 999}]})
        c.require(st == 409 and r3["error"] == "order_parameter_conflict",
                  "same order id different params -> 409", r3)

        base_m = f"{tag}-conf"
        st, _, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-cf-base", "points": [
            {"metric": base_m, "ts": 1, "version": 1, "value": 100}]})
        c.require(st == 200, "conflict base write")
        st, rc, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-cf-new", "points": [
            {"metric": base_m, "ts": 1, "version": 1, "value": 200}]})
        c.require(st == 409 and rc["error"] == "version_value_conflict",
                  "same point/ts/version different value -> 409", rc)
        # Atomic rollback: a good item in the same batch must not land.
        st, rb, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-cf-rollback", "points": [
            {"metric": base_m, "ts": 2, "version": 1, "value": 1},
            {"metric": base_m, "ts": 1, "version": 1, "value": 200}]})
        c.require(st == 409, "batch with conflicting item rolls back", rb)
        st, pm = points_map(client, base_m, 0, 10)
        vals = {p["ts"]: p["value"] for p in pm["points"]}
        c.require(vals == {1: 100}, "rollback leaves neither the good item nor the conflict", vals)
        # Same version + same value from another order is accepted.
        st, rs, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-cf-same", "points": [
            {"metric": base_m, "ts": 1, "version": 1, "value": 100}]})
        c.require(st == 200, "same point/ts/version SAME value accepted", rs)

    rec.run("contract", "validation-idempotency-conflicts", run)


# ---------------------------------------------------------------------------
# Suite 2: version resolution, erase semantics, big integers
# ---------------------------------------------------------------------------

def suite_semantics(client: Client, tag: str, rec: Recorder):
    def run(c: Case):
        m = f"{tag}-ver"
        for ver, val in [(1, 1), (2, 20), (3, 300)]:
            st, r, _ = post_json(client, "/api/v1/orders",
                                 {"order_id": f"{tag}-v{ver}", "points": [
                                     {"metric": m, "ts": 10, "version": ver, "value": val}]})
            c.require(st == 200, f"version {ver} write", r)
        st, pm = points_map(client, m, 0, 100)
        c.require({(p["ts"], p["version"], p["value"]) for p in pm["points"]} == {(10, 3, 300)},
                  "highest version wins at same ts", pm["points"])
        # A lower-version slot that never existed is writable as a new order
        # but must not cover the already-committed high version winner.
        mh = f"{tag}-highfirst"
        st, rh, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-hf-high", "points": [
            {"metric": mh, "ts": 11, "version": 5, "value": 500}]})
        c.require(st == 200, "high version first write", rh)
        st, rl, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-hf-low", "points": [
            {"metric": mh, "ts": 11, "version": 1, "value": 1}]})
        c.require(st == 200, "new lower-version slot accepted as an order", rl)
        st, pmh = points_map(client, mh, 0, 100)
        c.require(len(pmh["points"]) == 1 and pmh["points"][0]["version"] == 5
                  and pmh["points"][0]["value"] == 500,
                  "lower version does not overwrite high version", pmh["points"])

        # Closed-interval erase is inclusive and removes the interval.
        me = f"{tag}-erase"
        for t in (40, 41, 42):
            post_json(client, "/api/v1/orders", {"order_id": f"{tag}-e-init-{t}", "points": [
                {"metric": me, "ts": t, "version": 1, "value": t}]})
        st, re_, _ = post_json(client, "/api/v1/erase",
                               {"order_id": f"{tag}-erase-41", "metric": me, "start": 41, "end": 41})
        c.require(st == 200 and re_["op"] == "erase", "erase [41,41]", re_)
        st, pm = points_map(client, me, 0, 100)
        c.require([p["ts"] for p in pm["points"]] == [40, 42],
                  "closed interval erase removes exactly inclusive bounds", pm["points"])

        # Erase clears earlier-sequence points; a fresh v1 rewrite afterwards
        # is a new later-seq record and survives (the headline scenario rule).
        mr = f"{tag}-rewrite"
        post_json(client, "/api/v1/orders", {"order_id": f"{tag}-rw-old", "points": [
            {"metric": mr, "ts": 20, "version": 1, "value": 1}]})
        st, _, _ = post_json(client, "/api/v1/erase",
                          {"order_id": f"{tag}-rw-erase", "metric": mr, "start": 20, "end": 20})
        c.require(st == 200, "erase before rewrite")
        st, rw, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-rw-new", "points": [
            {"metric": mr, "ts": 20, "version": 1, "value": 7_000_000_002}]})
        c.require(st == 200, "v1 rewrite after erase accepted (old v1 cleared)", rw)
        st, pm = points_map(client, mr, 0, 100)
        c.require(len(pm["points"]) == 1 and pm["points"][0]["value"] == 7_000_000_002
                  and pm["points"][0]["version"] == 1,
                  "post-erase rewrite is the visible point", pm["points"])

        # Bucket aggregation: negatives, min/max and exact >int64 sums.
        mb = f"{tag}-bucket"
        big = 9_000_000_000_000_000_000
        pts = [{"metric": mb, "ts": 0, "version": 1, "value": -5},
               {"metric": mb, "ts": 500, "version": 1, "value": big},
               {"metric": mb, "ts": 999, "version": 1, "value": big},
               {"metric": mb, "ts": 1000, "version": 1, "value": 7}]
        st, r, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-bkt", "points": pts})
        c.require(st == 200, "bucket fixture write", r)
        st, bk, _ = get_json(client, f"/api/v1/buckets?metric={mb}&start=0&end=2000&step=1000")
        c.require(st == 200, "buckets query", bk)
        buckets = {b["bucket"]: b for b in bk["buckets"]}
        c.require(set(buckets) == {0, 1000}, "aligned non-empty buckets only", list(buckets))
        b0 = buckets[0]
        c.require(b0["count"] == 3 and b0["min"] == -5 and b0["max"] == big
                  and b0["sum"] == 2 * big - 5,
                  "bucket count/min/max/exact arbitrary-precision sum", b0)
        c.require(buckets[1000]["count"] == 1 and buckets[1000]["sum"] == 7, "second bucket", buckets[1000])

    rec.run("semantics", "version-erase-buckets", run)


# ---------------------------------------------------------------------------
# Suite 3: snapshot stream stability under concurrent mutation + compaction
# ---------------------------------------------------------------------------

def suite_stability(client: Client, tag: str, rec: Recorder):
    def run(c: Case):
        m = f"{tag}-stable"
        n = 20_000
        # Initial load in batches.
        for i in range(0, n, 5000):
            chunk = [{"metric": m, "ts": t, "version": 1, "value": t}
                     for t in range(i + 1, min(i + 5000, n) + 1)]
            st, r, _ = post_json(client, "/api/v1/orders",
                                 {"order_id": f"{tag}-st-init-{i}", "points": chunk})
            c.require(st == 200, f"stable init batch {i}", r)
        st, snap, _ = post_json(client, "/api/v1/snapshots", {})
        c.require(st == 200 and snap["status"] == "open", "open stability snapshot", snap)
        sid = snap["id"]
        pin_seq = snap["seq"]

        collected = {}

        def stream_snapshot():
            st, rows = points_map(client, m, 1, n, snap=sid, ndjson=True)
            collected["status"] = st
            collected["rows"] = rows

        th = threading.Thread(target=stream_snapshot, daemon=True)
        th.start()
        time.sleep(0.05)
        # Concurrent mutations against CURRENT while the snapshot stream is open.
        st, r1, _ = post_json(client, "/api/v1/orders", {"order_id": f"{tag}-st-more", "points": [
            {"metric": m, "ts": t, "version": 1, "value": t + 100000} for t in range(n + 1, n + 5001)]})
        c.soft(st == 200, "concurrent append during stream", r1)
        st, re_, _ = post_json(client, "/api/v1/erase",
                               {"order_id": f"{tag}-st-erase", "metric": m, "start": 1, "end": 5000})
        c.soft(st == 200, "concurrent erase during stream", re_)
        st, cmp_, _ = post_json(client, "/api/v1/compact", {})
        c.soft(st == 200, "concurrent compact during stream", cmp_.get("volume_bytes"))
        th.join(timeout=60)
        c.require(not th.is_alive(), "snapshot stream finished")
        rows = collected.get("rows")
        c.require(collected.get("status") == 200 and rows is not None, "ndjson snapshot stream 200")
        got = [(p["ts"], p["version"], p["value"]) for p in rows]
        expected = [(t, 1, t) for t in range(1, n + 1)]
        c.require(got == expected, "snapshot stream is the pinned view and stays ordered",
                  f"rows={len(got)} first={got[:2]} last={got[-2:]}")
        # Current view after the storm reflects erase + append.
        st, cur = points_map(client, m, 1, n + 5000)
        ts_list = [p["ts"] for p in cur["points"]]
        c.require(ts_list == sorted(ts_list), "current stream ascending")
        c.require(all(t not in ts_list for t in range(1, 5001)), "erase visible in current")
        c.require(all(t in ts_list for t in range(5001, n + 1)), "untouched range present")
        c.require(all(t in ts_list for t in range(n + 1, n + 5001)), "concurrent append present")
        # Close and compact to reclaim the snapshot before this shared server is reused.
        st, cl, _, _ = client.post(f"/api/v1/snapshots/{sid}/close")
        c.require(st == 200 and cl["status"] == "closed", "close stability snapshot", cl)
        st, cmp2, _ = post_json(client, "/api/v1/compact", {})
        c.require(st == 200, "final reclaim compaction", cmp2)
        rec.measurements["stability_stream_points"] = n

    rec.run("stability", "snapshot-stream-immune-to-mutation-compaction", run)


# ---------------------------------------------------------------------------
# Suite 4: the headline 160k scenario with resource ceilings
# ---------------------------------------------------------------------------

def suite_big_scenario(client: Client, tag: str, rec: Recorder, data_dir: Path | None):
    def run(c: Case):
        M = f"big{tag}"
        CHUNK = 20_000
        N_INIT = 160_000
        N_UP = 120_000
        ROUNDS = 5
        E_LO, E_HI = 40_000, 160_000
        R_LO, R_HI = 100_000, 110_000
        RW_BASE = 7_000_000_000

        def write_chunks(prefix: str, lo: int, hi: int, version_fn, value_fn, chunk=CHUNK):
            order = 0
            t = lo
            while t <= hi:
                t2 = min(t + chunk - 1, hi)
                pts = [{"metric": M, "ts": x, "version": version_fn(x), "value": value_fn(x)}
                       for x in range(t, t2 + 1)]
                oid = f"{tag}-{prefix}-{order:04d}"
                st, r, _ = post_json(client, "/api/v1/orders", {"order_id": oid, "points": pts})
                c.require(st == 200 and r.get("committed"), f"{prefix} chunk {order} [{t},{t2}]",
                          f"status={st} resp={r}")
                order += 1
                t = t2 + 1
            return order
        t0 = time.time()
        n_chunks_init = write_chunks("init", 1, N_INIT, lambda x: 1, lambda x: x)
        c.metrics["init_chunks"] = n_chunks_init
        # Idempotent replay of the very first init chunk.
        first = [{"metric": M, "ts": x, "version": 1, "value": x} for x in range(1, CHUNK + 1)]
        st, rep, _ = post_json(client, "/api/v1/orders",
                               {"order_id": f"{tag}-init-0000", "points": first})
        c.require(st == 200 and rep["idempotent"] is True, "init chunk replay idempotent", rep)

        # Open the snapshot AFTER the 160k initial load (pins the v1 state).
        st, snap, _ = post_json(client, "/api/v1/snapshots", {})
        c.require(st == 200 and snap["status"] == "open", "open big snapshot", snap)
        sid = snap["id"]
        pin_seq = snap["seq"]
        c.metrics["big_snapshot_id"] = sid
        c.metrics["big_pin_seq"] = pin_seq

        for rnd in range(1, ROUNDS + 1):
            nc = write_chunks(f"up{rnd}", 1, N_UP,
                              lambda x, r=rnd: r + 1,
                              lambda x, r=rnd: x + r * 1_000_000)
            c.soft(nc == 6, f"round {rnd} has 6 chunks", nc)
        # Spot-check the final upgrade round at boundaries.
        for t in (1, 39_999, 40_000, 60_000, 120_000):
            st, pm = points_map(client, M, t, t)
            if t <= N_UP:
                p = pm["points"][0]
                c.require(p["version"] == 6 and p["value"] == t + 5_000_000,
                          f"after 5 rounds ts={t} is v6", p)
            else:
                c.require(len(pm["points"]) == 1 and pm["points"][0]["version"] == 1,
                          f"ts={t} beyond upgrade range stays v1", pm["points"])

        st, er, _ = post_json(client, "/api/v1/erase",
                              {"order_id": f"{tag}-big-erase", "metric": M,
                               "start": E_LO, "end": E_HI})
        c.require(st == 200 and er["op"] == "erase", "big erase [40000,160000]", er)

        n_rw = write_chunks("rw", R_LO, R_HI, lambda x: 1, lambda x: RW_BASE + x, chunk=10_000)
        c.require(n_rw == 2, "rewrite 100000..110000 in 2 chunks (10000+1)", n_rw)

        st, stats0, _ = get_json(client, "/api/v1/stats")
        rss_before = stats0["memory_rss_bytes"]
        c.metrics["rss_before_compact"] = rss_before

        # --- compaction while the snapshot is OPEN: 10 MiB ceiling ---------
        st, cmp1, _ = post_json(client, "/api/v1/compact", {})
        c.require(st == 200, "open-snapshot compaction", cmp1)
        vol_open = cmp1["volume_bytes"]
        rss_open = cmp1.get("memory_rss_bytes", 0)
        c.metrics["volume_open_bytes"] = vol_open
        c.metrics["rss_open_bytes"] = rss_open
        c.require(vol_open <= OPEN_LIMIT, "open-snapshot compacted volume <= 10 MiB",
                  f"{vol_open} ({vol_open/MI:.2f} MiB)")
        if data_dir is not None:
            phys = sum(p.stat().st_size for p in data_dir.rglob("*") if p.is_file())
            c.metrics["physical_dir_open_bytes"] = phys
            c.require(phys <= OPEN_LIMIT, "physical data dir <= 10 MiB while snapshot open",
                      f"{phys/MI:.2f} MiB")
        if rss_open:
            c.require(rss_open <= RSS_LIMIT, "resident RSS <= 64 MiB after open compaction",
                      f"{rss_open/MI:.2f} MiB")

        # --- current state exact verification ------------------------------
        st, cur = points_map(client, M, 1, N_INIT)
        c.require(st == 200 and cur["count"] == 50_000, "current count = 50000", cur.get("count"))
        pts = cur["points"]
        c.require([p["ts"] for p in pts] == sorted(p["ts"] for p in pts), "current ascending")
        got = {p["ts"]: (p["version"], p["value"]) for p in pts}
        expected = {}
        for t in range(1, 40_000):           # 1..39999 final v6
            expected[t] = (6, t + 5_000_000)
        for t in range(R_LO, R_HI + 1):       # 100000..110000 post-erase v1
            expected[t] = (1, RW_BASE + t)
        c.require(set(got) == set(expected), "current key set exactly matches derived state",
                  f"got={len(got)} expected={len(expected)} "
                  f"missing={sorted(set(expected)-set(got))[:5]} extra={sorted(set(got)-set(expected))[:5]}")
        mism = [t for t in expected if got.get(t) != expected[t]]
        c.require(not mism, "all current (version,value) exact", f"mismatches={mism[:5]}")
        for absent in (40_000, 99_999, 110_001, 120_000, 120_001, 160_000):
            c.require(absent not in got, f"ts={absent} erased/absent", "")

        # NDJSON streaming of current yields the same set.
        st, rows = points_map(client, M, 1, N_INIT, ndjson=True)
        c.require(st == 200 and len(rows) == 50_000, "current NDJSON stream count", len(rows))
        c.require([p["ts"] for p in rows] == sorted(p["ts"] for p in rows), "NDJSON ascending")

        # Bucket aggregation cross-checked against the fetched points.
        st, bk, _ = get_json(client, f"/api/v1/buckets?metric={M}&start=1&end={N_INIT}&step=1000")
        c.require(st == 200, "current buckets", bk.get("count"))
        exp_b = {}
        for p in pts:
            b = (p["ts"] // 1000) * 1000
            a = exp_b.setdefault(b, [0, p["value"], p["value"], 0])
            a[0] += 1
            a[1] = min(a[1], p["value"])
            a[2] = max(a[2], p["value"])
            a[3] += p["value"]
        got_b = {b["bucket"]: b for b in bk["buckets"]}
        c.require(set(got_b) == set(exp_b), "bucket keys match", f"{len(got_b)} vs {len(exp_b)}")
        bad = []
        for b, (cnt, mn, mx, sm) in exp_b.items():
            gb = got_b[b]
            if (gb["count"], gb["min"], gb["max"], gb["sum"]) != (cnt, mn, mx, sm):
                bad.append((b, (cnt, mn, mx, sm), (gb["count"], gb["min"], gb["max"], gb["sum"])))
        c.require(not bad, "all bucket count/min/max/sum exact", bad[:3])
        st, bk1, _ = get_json(client, f"/api/v1/buckets?metric={M}&start=1&end={N_INIT}&step=1")
        c.require(st == 200 and bk1["count"] == 50_000, "step=1 yields one bucket per live point",
                  bk1.get("count"))

        # --- snapshot state: the pinned 160k initial v1 view --------------
        st, snapj, _ = get_json(client, f"/api/v1/snapshots/{sid}")
        c.require(st == 200 and snapj["status"] == "open", "snapshot still open", snapj)
        st, sp = points_map(client, M, 1, N_INIT, snap=sid)
        c.require(st == 200 and sp["count"] == 160_000, "snapshot count = 160000", sp.get("count"))
        spts = sp["points"]
        c.require([p["ts"] for p in spts] == list(range(1, 160_001)),
                  "snapshot is exactly ts 1..160000 ascending")
        c.require(all(p["version"] == 1 and p["value"] == p["ts"] for p in spts),
                  "snapshot retains initial v1 values", "")
        st, srows = points_map(client, M, 1, N_INIT, snap=sid, ndjson=True)
        c.require(st == 200 and len(srows) == 160_000, "snapshot NDJSON stream 160k", len(srows))
        st, sbk, _ = get_json(client, f"/api/v1/buckets?metric={M}&start=1&end={N_INIT}&step=1000&snapshot={sid}")
        exp_sb = {}
        for t in range(1, N_INIT + 1):
            b = (t // 1000) * 1000
            a = exp_sb.setdefault(b, [0, t, t, 0])
            a[0] += 1
            a[1] = min(a[1], t)
            a[2] = max(a[2], t)
            a[3] += t
        got_sb = {b["bucket"]: b for b in sbk["buckets"]}
        c.require(set(got_sb) == set(exp_sb), "snapshot bucket keys", "")
        sbad = [b for b, a in exp_sb.items()
                if (got_sb[b]["count"], got_sb[b]["min"], got_sb[b]["max"], got_sb[b]["sum"]) != tuple(a)]
        c.require(not sbad, "snapshot bucket aggregates exact", sbad[:3])

        # --- close snapshot, compact again: 3 MiB ceiling -------------------
        st, cl, _, _ = client.post(f"/api/v1/snapshots/{sid}/close")
        c.require(st == 200 and cl["status"] == "closed", "close big snapshot", cl)
        st, cmp2, _ = post_json(client, "/api/v1/compact", {})
        c.require(st == 200, "closed-snapshot compaction", cmp2)
        vol_closed = cmp2["volume_bytes"]
        rss_closed = cmp2.get("memory_rss_bytes", 0)
        c.metrics["volume_closed_bytes"] = vol_closed
        c.metrics["rss_closed_bytes"] = rss_closed
        c.require(vol_closed <= CLOSED_LIMIT, "closed compacted volume <= 3 MiB",
                  f"{vol_closed} ({vol_closed/MI:.2f} MiB)")
        if data_dir is not None:
            phys2 = sum(p.stat().st_size for p in data_dir.rglob("*") if p.is_file())
            c.metrics["physical_dir_closed_bytes"] = phys2
            c.require(phys2 <= CLOSED_LIMIT, "physical data dir <= 3 MiB after close",
                      f"{phys2/MI:.2f} MiB")
        if rss_closed:
            c.require(rss_closed <= RSS_LIMIT, "resident RSS <= 64 MiB after close compaction",
                      f"{rss_closed/MI:.2f} MiB")
        # Current state unchanged after close+compact.
        st, cur2 = points_map(client, M, 1, N_INIT)
        c.require(cur2["count"] == 50_000, "current still 50000 after close/compact", cur2.get("count"))
        got2 = {p["ts"]: (p["version"], p["value"]) for p in cur2["points"]}
        c.require(got2 == expected, "current exact after close/compact", "")
        # Closed snapshot materialization was reclaimed.
        st, _, _ = get_json(client, f"/api/v1/points?metric={M}&start=1&end={N_INIT}&snapshot={sid}")
        c.soft(st in (409, 200), "closed snapshot read either reclaimed(409) or served(200)", st)
        c.metrics["big_scenario_seconds"] = round(time.time() - t0, 1)
        rec.measurements.update({
            "big_init_points": N_INIT,
            "big_upgrade_point_versions": N_UP * ROUNDS,
            "big_erase_range": f"{E_LO}-{E_HI}",
            "big_rewrite_points": R_HI - R_LO + 1,
            "volume_open_MiB": round(vol_open / MI, 3),
            "volume_closed_MiB": round(vol_closed / MI, 3),
            "rss_open_MiB": round(rss_open / MI, 2) if rss_open else "n/a",
            "rss_closed_MiB": round(rss_closed / MI, 2) if rss_closed else "n/a",
            "big_scenario_seconds": c.metrics["big_scenario_seconds"],
        })

    rec.run("big_scenario", "160k-load-upgrade-erase-rewrite-volume-rss", run)


# ---------------------------------------------------------------------------
# Suite 5: concurrent mixed traffic
# ---------------------------------------------------------------------------

def suite_concurrency(client: Client, tag: str, rec: Recorder):
    def run(c: Case):
        M = f"{tag}-cc"
        workers = 16
        orders_per_worker = 20
        points_per_order = 500
        errors = []
        lock = threading.Lock()

        def worker(w: int):
            try:
                for o in range(orders_per_worker):
                    lo = w * 1_000_000 + o * points_per_order + 1
                    pts = [{"metric": M, "ts": lo + i, "version": 1, "value": lo + i}
                           for i in range(points_per_order)]
                    st, r, txt = post_json(client, "/api/v1/orders",
                                           {"order_id": f"{tag}-cc-w{w}-o{o}", "points": pts})
                    if st != 200 or not r.get("committed"):
                        with lock:
                            errors.append((w, o, st, txt[:200]))
            except Exception as e:
                with lock:
                    errors.append(("exc", w, repr(e)))

        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(worker, w) for w in range(workers)]
            # Fire compactions while writers are still running.
            def compactor():
                time.sleep(0.05)
                for _ in range(3):
                    st, r, _ = post_json(client, "/api/v1/compact", {})
                    if st != 200:
                        with lock:
                            errors.append(("compact", st, str(r)[:200]))
                    time.sleep(0.02)
            ct = threading.Thread(target=compactor)
            ct.start()
            for f in futs:
                f.result()
            ct.join()
        c.require(not errors, "all concurrent orders committed without errors", errors[:3])
        expected_total = workers * orders_per_worker * points_per_order
        st, pm = points_map(client, M, 1, workers * 1_000_000 + 100_000)
        c.require(st == 200 and pm["count"] == expected_total,
                  f"concurrent total {expected_total} points visible", pm.get("count"))
        ts_list = [p["ts"] for p in pm["points"]]
        c.require(ts_list == sorted(ts_list), "concurrent read ascending")
        # Every order is idempotent on replay.
        st, r, _ = post_json(client, "/api/v1/orders", {
            "order_id": f"{tag}-cc-w7-o3",
            "points": [{"metric": M, "ts": 7 * 1_000_000 + 3 * points_per_order + 1 + i,
                        "version": 1,
                        "value": 7 * 1_000_000 + 3 * points_per_order + 1 + i}
                       for i in range(points_per_order)]})
        c.require(st == 200 and r["idempotent"] is True, "concurrent order replay idempotent", r)
        st, cmp_, _ = post_json(client, "/api/v1/compact", {})
        c.require(st == 200, "final concurrent compact", cmp_.get("volume_bytes"))
        rec.measurements["concurrency_points"] = expected_total

    rec.run("concurrency", "16-workers-interleaved-orders-with-compaction", run)


# ---------------------------------------------------------------------------
# Suite 6: crash / recovery / residual cleanup (spawn mode only)
# ---------------------------------------------------------------------------

def suite_chaos(rec: Recorder, binary: Path, out: Path, tag: str):
    # --- C1: confirmed order survives SIGKILL + torn WAL tail -----------
    def torn_tail(c: Case):
        srv = ServerProc(out, "chaos-torn", binary)
        try:
            c.require(srv.wait(), "torn server healthy")
            cl = srv.client
            m = f"{tag}-torn"
            pts = [{"metric": m, "ts": t, "version": 1, "value": t * 2} for t in range(1, 1001)]
            st, r, _ = post_json(cl, "/api/v1/orders", {"order_id": f"{tag}-torn-a", "points": pts})
            c.require(st == 200, "confirmed order A", r)
            seq_a = r["seq"]
            srv.kill(signal.SIGKILL)
            # Simulate a half-written tail: valid magic/len but garbage payload+crc.
            wals = list((srv.data / "wal").glob("wal-*.log"))
            c.require(len(wals) >= 1, "WAL segment exists", [str(w) for w in wals])
            wf = wals[0]
            with open(wf, "ab") as f:
                f.write(b"TSW1" + (100).to_bytes(4, "big") + os.urandom(100) + b"\x00\x00\x00\x00")
                f.write(b"\x99\x88\x77\x66 half-written garbage tail")
            c.require(srv.restart(), "restart after torn tail")
            st, pm = points_map(cl, m, 1, 1000)
            c.require(st == 200 and pm["count"] == 1000
                      and all(p["value"] == p["ts"] * 2 for p in pm["points"]),
                      "confirmed A fully preserved after torn tail", pm.get("count"))
            st, rep, _ = post_json(cl, "/api/v1/orders", {"order_id": f"{tag}-torn-a", "points": pts})
            c.require(st == 200 and rep["idempotent"] is True and rep["seq"] == seq_a,
                      "A idempotent after recovery with same seq", rep)
            st, sj, _ = get_json(cl, "/api/v1/seq")
            c.require(sj["seq"] == seq_a, "sequence did not advance from torn frame", sj)
            st, rc, _ = post_json(cl, "/api/v1/orders", {"order_id": f"{tag}-torn-c", "points": [
                {"metric": m, "ts": 2000, "version": 1, "value": 7}]})
            c.require(st == 200 and rc["seq"] == seq_a + 1, "new order after recovery gets next seq", rc)
            st, cmp_, _ = post_json(cl, "/api/v1/compact", {})
            c.require(st == 200, "compact after torn recovery", cmp_)
            # Repeat recovery.
            c.require(srv.restart(), "second restart healthy")
            st, pm2 = points_map(cl, m, 1, 2000)
            c.require(st == 200 and pm2["count"] == 1001, "data stable across repeated recovery",
                      pm2.get("count"))
            st, rep2, _ = post_json(cl, "/api/v1/orders", {"order_id": f"{tag}-torn-a", "points": pts})
            c.require(rep2["idempotent"] is True and rep2["seq"] == seq_a,
                      "idempotency stable across repeated recovery", rep2)
            leftovers = list((srv.data / "tmp").glob("*")) + [p for p in (srv.data / "seg").iterdir()
                                                               if p.suffix == ".tmp"]
            c.require(not leftovers, "no temp residual files", leftovers)
            logtxt = (srv.dir / "server-restart.log").read_text(errors="replace") if (srv.dir / "server-restart.log").exists() else ""
            c.soft("torn WAL tail" in logtxt, "recovery logged torn WAL tail truncation",
                   "recovery message present" if "torn WAL tail" in logtxt else "not logged")
        finally:
            srv.cleanup()
    rec.run("chaos", "torn-wal-tail-powerloss-recovery", torn_tail)

    # --- C2: two interleaved large orders, kill mid-flight ---------------
    def interleaved_kill(c: Case):
        rnd = random.Random(20261211)
        for it in range(3):
            srv = ServerProc(out, f"chaos-interleave-{it}", binary)
            try:
                c.require(srv.wait(), f"interleave {it} healthy")
                cl = srv.client
                specs = []
                bodies = {}
                for oi, name in enumerate(("a", "b")):
                    m = f"{tag}-il{it}-{name}"
                    n = 50_000
                    pts = [{"metric": m, "ts": t, "version": 1, "value": t + oi} for t in range(1, n + 1)]
                    body = {"order_id": f"{tag}-il{it}-order-{name}", "points": pts}
                    bodies[name] = body
                    specs.append((name, m, body))

                results = {}

                def fire(name, body):
                    st, obj, txt, _ = cl.post("/api/v1/orders", body=body, timeout=120)
                    results[name] = (st, obj, txt[:120])

                threads = [threading.Thread(target=fire, args=(n, b), daemon=True)
                           for n, _, b in specs]
                for t in threads:
                    t.start()
                delay = [0.05, 0.18, 0.5][it]
                time.sleep(delay)
                srv.kill(signal.SIGKILL)
                for t in threads:
                    t.join(timeout=5)
                c.require(srv.restart(), f"interleave {it} restart")
                cl = srv.client
                confirmed = {}
                for name, m, body in specs:
                    st, rep, _ = post_json(cl, "/api/v1/orders", body)
                    # Re-post: idempotent if the original frame committed, else a fresh commit.
                    c.require(st == 200, f"replay/commit order {name} after crash", rep)
                    confirmed[name] = bool(rep.get("idempotent"))
                    st, pm = points_map(cl, m, 1, 50_000)
                    c.require(st == 200 and pm["count"] == 50_000,
                              f"order {name} is all-or-nothing (50000 points)", pm.get("count"))
                st, cmp_, _ = post_json(cl, "/api/v1/compact", {})
                c.require(st == 200, f"interleave {it} compact after recovery", cmp_.get("volume_bytes"))
                c.require(srv.restart(), f"interleave {it} second restart")
                for name, m, body in specs:
                    st, pm = points_map(cl, m, 1, 50_000)
                    c.require(pm["count"] == 50_000, f"order {name} survives repeated recovery", pm.get("count"))
                c.metrics[f"interleave_iter{it}_confirmed"] = confirmed
            finally:
                srv.cleanup()
    rec.run("chaos", "interleaved-orders-kill-halfwrite-atomicity", interleaved_kill)

    # --- C3: kill during compaction -------------------------------------
    def compact_interrupt(c: Case):
        for it in range(3):
            srv = ServerProc(out, f"chaos-compact-{it}", binary)
            try:
                c.require(srv.wait(), f"compact-interrupt {it} healthy")
                cl = srv.client
                m = f"{tag}-ci{it}"
                for ch in range(4):
                    pts = [{"metric": m, "ts": ch * 10_000 + i, "version": 1, "value": i}
                           for i in range(1, 10_001)]
                    st, r, _ = post_json(cl, "/api/v1/orders",
                                         {"order_id": f"{tag}-ci{it}-w{ch}", "points": pts})
                    c.require(st == 200, f"ci {it} write chunk {ch}", r)
                st, snap, _ = post_json(cl, "/api/v1/snapshots", {})
                c.require(st == 200, f"ci {it} snapshot", snap)
                sid = snap["id"]
                cmp_result = {}

                def do_compact():
                    st, obj, txt, _ = cl.post("/api/v1/compact", body={}, timeout=120)
                    cmp_result["st"] = st
                    cmp_result["obj"] = obj

                th = threading.Thread(target=do_compact, daemon=True)
                th.start()
                time.sleep([0.02, 0.08, 0.25][it])
                srv.kill(signal.SIGKILL)
                th.join(timeout=5)
                c.require(srv.restart(), f"compact-interrupt {it} restart")
                st, pm = points_map(cl, m, 0, 40_000)
                c.require(st == 200 and pm["count"] == 40_000,
                          f"ci {it} all 40k points survive compaction interruption", pm.get("count"))
                st, sj, _ = get_json(cl, f"/api/v1/snapshots/{sid}")
                c.soft(st == 200, f"ci {it} snapshot registry survives", st)
                st, cmp2, _ = post_json(cl, "/api/v1/compact", {})
                c.require(st == 200, f"ci {it} compaction succeeds after crash", cmp2.get("volume_bytes"))
                c.require(srv.restart(), f"ci {it} repeated restart")
                st, pm2 = points_map(cl, m, 0, 40_000)
                c.require(pm2["count"] == 40_000, f"ci {it} stable after repeated recovery", pm2.get("count"))
                tmp_left = list((srv.data / "tmp").glob("*"))
                c.require(not tmp_left, f"ci {it} temp files cleaned", [p.name for p in tmp_left])
            finally:
                srv.cleanup()
    rec.run("chaos", "compaction-interrupted-restart-recovery", compact_interrupt)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def find_binary(explicit: str | None) -> Path | None:
    if explicit:
        p = Path(explicit)
        return p if p.exists() else None
    env = os.environ.get("TSSTORE_BIN")
    if env and Path(env).exists():
        return Path(env)
    cand = ROOT / "bin" / "tsstore"
    if cand.exists():
        return cand
    cand2 = Path("/tmp/tsstore-test")
    if cand2.exists():
        return cand2
    return None


def main():
    ap = argparse.ArgumentParser(description="tsstore acceptance self-test")
    ap.add_argument("--output-dir", default=None,
                    help="directory for per-case outputs/report (default: private mktemp dir)")
    ap.add_argument("--base-url", default=None,
                    help="test an already-running service (e.g. http://127.0.0.1:8080); no chaos spawn")
    ap.add_argument("--binary", default=None, help="path to tsstore binary (default: ./bin/tsstore)")
    ap.add_argument("--keep", action="store_true", help="keep the default temp output directory")
    ap.add_argument("--only", default=None, help="run only suites whose name contains this substring")
    args = ap.parse_args()

    if args.output_dir:
        out = Path(args.output_dir).resolve()
        out.mkdir(parents=True, exist_ok=True)
        cleanup = False
    else:
        out = Path(subprocess.run(["mktemp", "-d", "/tmp/solo-check.XXXXXXXX"],
                                  capture_output=True, text=True).stdout.strip())
        cleanup = not args.keep
    print(f"== tsstore self-test ==\noutput: {out}")

    rec = Recorder(out)
    tag = uuid.uuid4().hex[:8]
    mode = "base-url" if args.base_url else "spawn"
    only = args.only

    def wanted(name: str) -> bool:
        return only is None or only in name

    main_srv = None
    big_srv = None
    try:
        if args.base_url:
            client = Client(args.base_url)
            if not wait_health(client):
                print(f"FATAL: service at {args.base_url} did not become healthy", file=sys.stderr)
                return 2
            if wanted("contract"):
                suite_contract(client, tag, rec)
            if wanted("semantics"):
                suite_semantics(client, tag, rec)
            if wanted("stability"):
                suite_stability(client, tag, rec)
            if wanted("big"):
                suite_big_scenario(client, tag, rec, None)
            if wanted("concurrency"):
                suite_concurrency(client, tag, rec)
            if wanted("chaos"):
                rec.run("chaos", "skipped-in-base-url-mode",
                        lambda c: c.skip("process crash injection requires spawn mode; "
                                         "use scripts/selftest.py without --base-url"))
        else:
            binary = find_binary(args.binary)
            if binary is None:
                print("FATAL: tsstore binary not found. Build it with scripts/run_checks.sh or "
                      "pass --binary /path/to/tsstore, or use --base-url.", file=sys.stderr)
                return 2
            print(f"binary: {binary}")
            if wanted("contract") or wanted("semantics") or wanted("stability") or wanted("concurrency"):
                main_srv = ServerProc(out, "main", binary)
                if not main_srv.wait():
                    print("FATAL: main server failed health; see servers/main/server.log", file=sys.stderr)
                    return 2
                client = main_srv.client
                if wanted("contract"):
                    suite_contract(client, tag, rec)
                if wanted("semantics"):
                    suite_semantics(client, tag, rec)
                if wanted("stability"):
                    suite_stability(client, tag, rec)
                if wanted("concurrency"):
                    suite_concurrency(client, tag, rec)
            if wanted("big"):
                big_srv = ServerProc(out, "big", binary)
                if not big_srv.wait():
                    print("FATAL: big-scenario server failed health; see servers/big/server.log", file=sys.stderr)
                    return 2
                suite_big_scenario(big_srv.client, tag, rec, big_srv.data)
            if wanted("chaos"):
                suite_chaos(rec, binary, out, tag)
    finally:
        if main_srv is not None:
            main_srv.cleanup()
        if big_srv is not None:
            big_srv.cleanup()

    passed, failed = rec.write_summary(mode, args.base_url)
    print(f"\n== {passed}/{len(rec.cases)} cases passed ==")
    print(f"report: {out / 'report.md'}")
    print(f"summary: {out / 'summary.json'}")
    if cleanup and failed == 0:
        import shutil
        shutil.rmtree(out, ignore_errors=True)
        print(f"temp output removed: {out}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
