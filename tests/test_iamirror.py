"""End-to-end tests against a fake Internet Archive and a misbehaving source.

Run:  python -m unittest -v tests.test_iamirror
"""

import hashlib
import json
import os
import re
import threading
import time
import unittest

REAL_SLEEP = time.sleep          # tests disable time.sleep for the code under test
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

# --- fake servers ---------------------------------------------------------


def blob(n: int, seed: int = 0) -> bytes:
    return bytes((i * 31 + seed) % 251 for i in range(n))


class World:
    def __init__(self):
        self.reset()

    def reset(self):
        self.items = {}            # item -> {"meta": {}, "files": {key: bytes}}
        self.multipart = {}        # upload_id -> {item, key, parts}
        self.fail_put_503 = 0      # next N PUTs answer 503 SlowDown
        self.over_limit = 0        # next N check_limit calls say over limit
        self.multipart_enabled = True
        self.drop_once = set()     # source paths that drop the connection once
        self.fail_once = set()     # source paths that 404 once
        self.requests = []
        self.active = 0
        self.max_active = 0
        self.put_delay = 0.05
        self.mu = threading.Lock()


W = World()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body=b"", headers=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    # ---- routing
    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        W.requests.append(("GET", u.path))
        if u.path.startswith("/src/"):
            return self.source(u.path)
        if u.path == "/s3/" and "check_limit" in q:
            over = 1 if W.over_limit > 0 else 0
            W.over_limit = max(0, W.over_limit - 1)
            return self._send(200, {"over_limit": over})
        if u.path.startswith("/api/metadata/"):
            item = u.path.split("/")[3]
            it = W.items.get(item)
            if not it:
                return self._send(200, {})
            return self._send(200, {"metadata": it["meta"], "files": [
                {"name": k, "size": str(len(v)), "md5": hashlib.md5(v).hexdigest()}
                for k, v in list(it["files"].items())], "is_dark": it.get("dark", False)})
        if u.path.startswith("/api/download/"):
            _, _, _, item, key = u.path.split("/", 4)
            data = W.items.get(item, {}).get("files", {}).get(unquote(key))
            return self._send(200, data) if data is not None else self._send(404)
        if u.path == "/api/services/tasks.php":
            return self._send(200, {"success": True, "value": {"summary": {"queued": 0, "running": 0}}})
        self._send(404)

    def do_HEAD(self):
        u = urlparse(self.path)
        size, _ = self.src_info(u.path)
        if size is None:
            return self._send(404)
        self.send_response(200)
        if "nolen" not in u.path:
            self.send_header("Content-Length", str(size))
        self.send_header("ETag", f'"{size}"')
        self.end_headers()

    def do_PUT(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        body = self._body()
        W.requests.append(("PUT", u.path))
        assert self.headers.get("authorization", "").startswith("LOW ")
        if W.fail_put_503 > 0 and "/test-data/" in u.path:
            W.fail_put_503 -= 1
            return self._send(503, b"<Error><Code>SlowDown</Code></Error>", {"Retry-After": "0"})
        _, _, item, key = u.path.split("/", 3)
        key = unquote(key)
        if item == "test-data":
            with W.mu:
                W.active += 1
                W.max_active = max(W.max_active, W.active)
            REAL_SLEEP(W.put_delay)
            with W.mu:
                W.active -= 1
        if "uploadId" in q:
            W.multipart[q["uploadId"][0]]["parts"][int(q["partNumber"][0])] = body
            return self._send(200, headers={"ETag": f'"{hashlib.md5(body).hexdigest()}"'})
        it = W.items.setdefault(item, {"meta": {}, "files": {}})
        for h, v in self.headers.items():
            if h.lower().startswith("x-archive-meta-"):
                it["meta"].setdefault(h[15:].lower(), unquote(v[4:-1]) if v.startswith("uri(") else v)
        it["files"][key] = body
        self._send(200)

    def do_POST(self):
        u = urlparse(self.path)
        q = parse_qs(u.query, keep_blank_values=True)
        body = self._body()
        if u.path.startswith("/api/metadata/"):
            item = u.path.split("/")[3]
            form = parse_qs(body.decode())
            meta = W.items[item]["meta"]
            for op in json.loads(form["-patch"][0]):
                k = op["path"].lstrip("/")
                if op["op"] == "remove":
                    meta.pop(k, None)
                else:
                    meta[k] = op["value"]
            return self._send(200, {"success": True})
        _, _, item, key = u.path.split("/", 3)
        key = unquote(key)
        if "uploads" in q:
            if not W.multipart_enabled:
                return self._send(501, b"<Error><Code>NotImplemented</Code></Error>")
            uid = f"up{len(W.multipart) + 1}"
            W.multipart[uid] = {"item": item, "key": key, "parts": {}}
            return self._send(200, f"<InitiateMultipartUploadResult><UploadId>{uid}</UploadId>"
                                   f"</InitiateMultipartUploadResult>".encode())
        if "uploadId" in q:
            mp = W.multipart.pop(q["uploadId"][0])
            data = b"".join(mp["parts"][i] for i in sorted(mp["parts"]))
            W.items.setdefault(item, {"meta": {}, "files": {}})["files"][key] = data
            return self._send(200, b"<CompleteMultipartUploadResult/>")
        self._send(404)

    def do_DELETE(self):
        self._send(204)

    # ---- source server: /src/<size>[/norange][/nolen]
    def src_info(self, path):
        m = re.match(r"/src/(\d+)", path)
        return (int(m.group(1)), path) if m else (None, path)

    def source(self, path):
        size, _ = self.src_info(path)
        if "missing" in path:
            return self._send(404)
        if path in W.fail_once:
            W.fail_once.discard(path)
            return self._send(404)
        data = blob(size)
        start = 0
        rng = self.headers.get("Range")
        if rng and "norange" not in path:
            start = int(re.match(r"bytes=(\d+)-", rng).group(1))
        chunk = data[start:]
        self.send_response(206 if start else 200)
        if "nolen" not in path:
            self.send_header("Content-Length", str(len(chunk)))
        if "norange" not in path:
            self.send_header("Accept-Ranges", "bytes")
        self.send_header("Connection", "close")
        self.end_headers()
        if path in W.drop_once and not start:
            W.drop_once.discard(path)
            self.wfile.write(chunk[: len(chunk) // 3])     # then hang up mid-file
            self.close_connection = True
            return
        self.wfile.write(chunk)
        self.close_connection = True


SERVER = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=SERVER.serve_forever, daemon=True).start()
BASE = f"http://127.0.0.1:{SERVER.server_address[1]}"
os.environ["IA_S3_URL"] = f"{BASE}/s3"
os.environ["IA_API_URL"] = f"{BASE}/api"

from iamirror import http, state  # noqa: E402  (env must be set first)
from iamirror.engine import Runner  # noqa: E402
from iamirror.http import new_session  # noqa: E402
from iamirror.ia import IA  # noqa: E402
from iamirror.state import LockHeld  # noqa: E402

http.backoff = lambda *a, **k: None           # no real sleeping in tests
state.time.sleep = lambda *_: None

CTL = "test-control"


def cfg(urls, **defaults):
    return {"control_item": CTL, "defaults": {"part_size_mb": 1, **defaults},
            "jobs": [{"name": "j", "item": "test-data", "license": "https://example.org/l",
                      "source": {"type": "url", "urls": [f"{BASE}{u}" for u in urls]}}]}


def run(c, **kw):
    s = new_session()
    r = Runner(c, IA(s, "k", "s"), s, None, **kw)
    code = r.run()
    return r, code


def stored(key):
    return W.items["test-data"]["files"][key]


def manifest():
    return json.loads(W.items[CTL]["files"]["manifest.json"])


class T(unittest.TestCase):
    def setUp(self):
        W.reset()

    def test_single_put_with_source_drop_resumes_via_range(self):
        W.drop_once.add("/src/300000")
        r, code = run(cfg(["/src/300000"]))
        self.assertEqual(code, 0)
        self.assertEqual(stored("300000"), blob(300000))
        e = next(iter(manifest()["files"].values()))
        self.assertEqual(e["md5"], hashlib.md5(blob(300000)).hexdigest())
        self.assertEqual(e["status"], "verified")           # checked at the end of the run

    def test_slowdown_503_retries_and_restarts_source(self):
        W.fail_put_503 = 2
        W.over_limit = 2
        r, code = run(cfg(["/src/200000"]))
        self.assertEqual(code, 0)
        self.assertEqual(stored("200000"), blob(200000))
        self.assertEqual(W.fail_put_503, 0)                 # the 503s really hit the data PUT
        self.assertEqual(sum(1 for m, p in W.requests if m == "GET" and p == "/src/200000"), 3)

    def test_multipart_for_large_files(self):
        r, code = run(cfg(["/src/3500000"], multipart_threshold_mb=1))
        self.assertEqual(code, 0)
        self.assertEqual(stored("3500000"), blob(3500000))
        puts = [p for m, p in W.requests if m == "PUT" and "3500000" in p]
        self.assertEqual(len(puts), 4)      # 1 MiB parts: 3 full + 1 partial
        gets = [p for m, p in W.requests if m == "GET" and p == "/src/3500000"]
        self.assertEqual(len(gets), 4)      # a fresh ranged GET per part

    def test_parts_of_one_file_upload_in_parallel(self):
        W.put_delay = 0.4                                     # IA slower than the source, as live
        r, code = run(cfg(["/src/6500000"], multipart_threshold_mb=1, part_concurrency=3))
        self.assertEqual(code, 0)
        self.assertEqual(stored("6500000"), blob(6500000))   # parts reassembled in order
        self.assertGreater(W.max_active, 1)                   # really concurrent
        self.assertLessEqual(W.max_active, 3)                 # but capped
        self.assertEqual(manifest()["files"][next(iter(manifest()["files"]))]["status"], "verified")

    def test_failed_part_fails_the_file_and_retries(self):
        W.fail_put_503 = 10 ** 6                              # every data PUT fails
        r, code = run(cfg(["/src/3500000"], multipart_threshold_mb=1, part_concurrency=3,
                          max_attempts_per_file=1, retry_delay_s=0))
        self.assertEqual(code, 1)
        self.assertNotIn("3500000", W.items.get("test-data", {"files": {}})["files"])

    def test_unknown_length_uses_multipart(self):
        r, code = run(cfg(["/src/1500000/nolen"]))
        self.assertEqual(code, 0)
        self.assertEqual(stored("nolen"), blob(1500000))

    def test_unknown_length_without_multipart_buffers_in_ram(self):
        W.multipart_enabled = False
        r, code = run(cfg(["/src/900000/nolen"]))
        self.assertEqual(code, 0)
        self.assertEqual(stored("nolen"), blob(900000))

    def test_unknown_length_over_buffer_cap_fails_cleanly(self):
        W.multipart_enabled = False
        r, code = run(cfg(["/src/2500000/nolen"], max_buffer_mb=1))
        self.assertEqual(code, 1)
        e = next(iter(manifest()["files"].values()))
        self.assertEqual(e["status"], "failed")
        self.assertIn("max_buffer_mb", e["error"])

    def test_rerun_skips_and_lost_manifest_adopts(self):
        run(cfg(["/src/100000", "/src/120000"]))
        r, _ = run(cfg(["/src/100000", "/src/120000"]))
        self.assertEqual(r.stats["skipped"], 2)
        del W.items[CTL]["files"]["manifest.json"]       # simulate lost state
        r, _ = run(cfg(["/src/100000", "/src/120000"]))
        self.assertEqual(r.stats["adopted"], 2)
        self.assertEqual(r.stats["uploaded"], 0)

    def test_verify_catches_corruption_and_next_run_repairs(self):
        run(cfg(["/src/100000"]))
        W.items["test-data"]["files"]["100000"] = b"x" * 100000   # same size, wrong bytes
        s = new_session()
        code = Runner(cfg(["/src/100000"]), IA(s, "k", "s"), s, None).verify()
        self.assertEqual(code, 1)
        self.assertEqual(next(iter(manifest()["files"].values()))["status"], "pending")
        r, code = run(cfg(["/src/100000"]))
        self.assertEqual(r.stats["uploaded"], 1)
        self.assertEqual(stored("100000"), blob(100000))
        s = new_session()
        self.assertEqual(Runner(cfg(["/src/100000"]), IA(s, "k", "s"), s, None).verify(), 0)

    def test_verify_leaves_files_still_processing_on_ia(self):
        run(cfg(["/src/100000"]))
        del W.items["test-data"]["files"]["100000"]        # not listed yet...
        orig = IA.pending_tasks
        IA.pending_tasks = lambda self, item: 3 if item == "test-data" else 0  # data item busy
        try:
            s = new_session()
            code = Runner(cfg(["/src/100000"]), IA(s, "k", "s"), s, None).verify()
        finally:
            IA.pending_tasks = orig
        self.assertEqual(code, 0)
        self.assertNotEqual(next(iter(manifest()["files"].values()))["status"], "pending")

    def test_failed_source_counts_attempts_then_parks(self):
        c = cfg(["/src/10/missing"], max_attempts_per_file=2)
        run(c)
        run(c)
        r, _ = run(c)
        self.assertEqual(r.stats["parked"], 1)
        e = next(iter(manifest()["files"].values()))
        self.assertEqual((e["status"], e["attempts"]), ("failed", 2))

    def test_lock_blocks_second_worker_and_is_released(self):
        run(cfg(["/src/1000"]))
        self.assertNotIn("iamirror_lock", W.items[CTL]["meta"])     # released
        W.items[CTL]["meta"]["iamirror_lock"] = "other-host|9999999999"
        with self.assertRaises(LockHeld):
            run(cfg(["/src/1000"]))
        W.items[CTL]["meta"]["iamirror_lock"] = "other-host|1"          # expired
        _, code = run(cfg(["/src/1000"]))
        self.assertEqual(code, 0)

    def test_slow_ia_queue_does_not_fail_the_lock(self):
        run(cfg(["/src/1000"]))                      # creates the control item
        orig_patch = IA.patch_metadata
        IA.patch_metadata = lambda *a, **k: None     # writes accepted but never applied
        state.State.LOCK_CONFIRM_S = 0
        try:
            r, code = run(cfg(["/src/1000", "/src/2000"]))
        finally:
            IA.patch_metadata = orig_patch
            state.State.LOCK_CONFIRM_S = 1800
        self.assertEqual(code, 0)
        self.assertEqual(r.stats["uploaded"], 1)

    def test_runtime_budget_stops_early_and_saves(self):
        s = new_session()
        r = Runner(cfg(["/src/1000", "/src/2000"]), IA(s, "k", "s"), s, 0.000001)
        r.run()
        self.assertEqual(r.stats["uploaded"], 0)
        self.assertIn("manifest.json", W.items[CTL]["files"])

    def test_audit_hash_kinds(self):
        from iamirror.engine import _hash_kind
        self.assertEqual(_hash_kind("hf:model:r:f", "a" * 64), "sha256")
        self.assertEqual(_hash_kind("hf:model:r:f", "a" * 40), "gitsha1")
        self.assertEqual(_hash_kind("gdrive:x", "a" * 32), "md5")
        self.assertIsNone(_hash_kind("url:x", '"etag"'))
        self.assertIsNone(_hash_kind("url:x", "a" * 40))

    def test_audit_streams_back_and_compares(self):
        run(cfg(["/src/50000"]))
        m = manifest()
        e = next(iter(m["files"].values()))
        e["fingerprint"] = hashlib.sha256(blob(50000)).hexdigest()   # pretend source published sha256
        W.items[CTL]["files"]["manifest.json"] = json.dumps(m).encode()
        s = new_session()
        c = cfg(["/src/50000"])
        r = Runner(c, IA(s, "k", "s"), s, None)
        import iamirror.engine as eng
        orig = eng.resolve
        eng.resolve = lambda sess, src: []                          # source listing not needed
        try:
            self.assertEqual(r.audit(), 0)
            W.items["test-data"]["files"]["50000"] = b"y" * 50000
            self.assertEqual(r.audit(), 1)
        finally:
            eng.resolve = orig

    def test_parallel_uploads_of_different_files(self):
        urls = [f"/src/{20000 + i}" for i in range(8)]
        r, code = run(cfg(urls, workers=4))
        self.assertEqual(code, 0)
        for u in urls:
            self.assertEqual(stored(u.split("/")[-1]), blob(int(u.split("/")[-1])))
        self.assertGreater(W.max_active, 1)                 # really concurrent
        self.assertLessEqual(W.max_active, 4)               # but capped
        self.assertEqual(len(manifest()["files"]), 8)
        self.assertTrue(all(e["status"] == "verified" for e in manifest()["files"].values()))

    def test_end_of_run_retry_recovers_a_failed_file(self):
        W.fail_once.add("/src/7000/flaky")
        r, code = run(cfg(["/src/7000/flaky", "/src/8000"], retry_delay_s=0))
        self.assertEqual(code, 0)
        self.assertEqual(r.stats["retried_ok"], 1)
        self.assertEqual(stored("flaky"), blob(7000))

    def test_defers_files_that_cannot_finish_in_time(self):
        s = new_session()
        c = cfg(["/src/3000000"], assumed_mibps=0.001)     # would need ~50 min
        r = Runner(c, IA(s, "k", "s"), s, 600)              # 10 min budget
        self.assertEqual(r.run(), 0)
        self.assertEqual(r.stats["deferred"], 1)
        self.assertNotIn("test-data", W.items)

    def test_post_run_checks_record_audit_outcome(self):
        run(cfg(["/src/4000"]))
        e = next(iter(manifest()["files"].values()))
        self.assertEqual(e["status"], "verified")
        self.assertEqual(e["audit_skip"], "source publishes no hash")   # plain URL: ETag only

    def test_license_required(self):
        c = cfg(["/src/1000"])
        del c["jobs"][0]["license"]
        with self.assertRaises(ValueError):
            run(c)


if __name__ == "__main__":
    unittest.main()
