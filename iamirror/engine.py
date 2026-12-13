"""The run loop: resolve sources, reconcile with IA, copy what's missing."""

from __future__ import annotations

import hashlib
import logging
import posixpath
import signal
import threading
import time
from itertools import zip_longest
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from urllib.parse import quote

from . import http
from .ia import API, IA, MultipartUnsupported, check_identifier
from .resolvers import SourceFile, resolve
from .source import SourceStream
from .state import State, now_iso

log = logging.getLogger("iamirror")

MiB = 1 << 20

DEFAULTS = {
    "collection": "opensource",      # the collection any account may upload to
    "mediatype": "data",
    "part_size_mb": 100,             # RAM used per multipart part
    "part_concurrency": 4,           # parts of ONE file uploaded at the same time
    "multipart_threshold_mb": 2048,  # files above this use multipart
    "max_buffer_mb": 512,            # unknown-size files without multipart support
    "max_item_gb": 0,                # 0 = no sharding; else roll over to item-2, item-3...
    "max_attempts_per_file": 5,      # across runs, then the file is parked as 'failed'
    "on_source_change": "reupload",  # or 'ignore'
    "workers": 4,                    # files uploaded at the same time
    "retry_delay_s": 120,            # pause before the end-of-run retry pass
    "assumed_mibps": 2,              # pessimistic IA speed: don't start what can't finish
    "post_run_checks": True,         # verify + audit new uploads at the end of each run
    "settle_wait_min": 60,           # max wait for IA to finish processing before checks
}


class Stop(Exception):
    pass


def _sigterm(*_):
    raise Stop("SIGTERM")


class Runner:
    def __init__(self, cfg: dict, ia: IA, sess, max_runtime_s: float | None):
        self.cfg = cfg
        self.ia = ia
        self.deadline = time.time() + max_runtime_s if max_runtime_s else None
        self.defaults = {**DEFAULTS, **(cfg.get("defaults") or {})}
        ctl = check_identifier(cfg["control_item"])
        self.state = State(ia, ctl, {
            "mediatype": "data", "collection": self.defaults["collection"],
            "title": f"iamirror control item ({ctl})",
            "description": "State for an iamirror pipeline. Do not edit by hand."})
        self.stats = {"uploaded": 0, "skipped": 0, "adopted": 0, "failed": 0,
                      "parked": 0, "retried_ok": 0, "deferred": 0}
        self._files_cache: dict[str, dict] = {}
        self._mu = threading.Lock()
        self.stopping = threading.Event()
        self.interrupted = False
        self.uploaded_now: set[str] = set()      # manifest ids uploaded by this run
        self.started = now_iso()

    @property
    def sess(self):
        return http.thread_session()

    def inc(self, key: str, n: int = 1) -> None:
        with self._mu:
            self.stats[key] += n

    # -- helpers ----------------------------------------------------------
    def opt(self, job: dict, key: str):
        return job.get(key, self.defaults[key])

    def time_left(self) -> bool:
        return not self.stopping.is_set() and (self.deadline is None or time.time() < self.deadline)

    def fits(self, size: int | None, job: dict | None = None) -> bool:
        """Would a transfer of `size` bytes finish before the deadline at a
        pessimistic speed? Avoids starting a 6 GB upload minutes before GitHub
        kills the runner."""
        if not self.time_left():
            return False
        if self.deadline is None or not size:
            return True
        mibps = float((job or {}).get("assumed_mibps", self.defaults["assumed_mibps"]))
        return time.time() + size / (mibps * MiB) < self.deadline

    def ia_files(self, item: str, refresh: bool = False) -> dict:
        with self._mu:
            cached = None if refresh else self._files_cache.get(item)
        if cached is None:
            cached = self.ia.files(item)
            with self._mu:
                self._files_cache[item] = cached
        return cached

    def forget_files(self, item: str) -> None:
        with self._mu:
            self._files_cache.pop(item, None)

    def pool(self, job: dict | None = None) -> ThreadPoolExecutor:
        n = max(1, int((job or {}).get("workers", self.defaults["workers"])))
        return ThreadPoolExecutor(max_workers=n, thread_name_prefix="w")

    def run_pool(self, job, fn, items, checkpoint_s: float = 300) -> None:
        ex = self.pool(job)
        try:
            self.drain({ex.submit(fn, x) for x in items}, checkpoint_s)
        finally:
            # on interruption don't wait for in-flight uploads: their files stay
            # un-recorded and the next run redoes or adopts them
            ex.shutdown(wait=not self.stopping.is_set(), cancel_futures=True)

    def drain(self, futures: set, checkpoint_s: float = 300) -> None:
        """Wait for worker futures, checkpointing the manifest as they finish.
        Ctrl-C / SIGTERM arrive in this (main) thread."""
        try:
            while futures:
                done, futures = wait(futures, timeout=30, return_when=FIRST_COMPLETED)
                for f in done:
                    f.result()             # surface unexpected errors
                self.state.maybe_checkpoint(every_s=checkpoint_s)
        except BaseException:
            self.stopping.set()
            for f in futures:
                f.cancel()
            raise

    def pick_item(self, job: dict, sf: SourceFile) -> str:
        base = check_identifier(job["item"])
        limit = float(self.opt(job, "max_item_gb")) * (1 << 30)
        if not limit:
            return base
        used: dict[str, int] = {}
        with self.state.mutex:
            for e in self.state.data["files"].values():
                if e.get("job") == job["name"] and e.get("status") in ("uploaded", "verified"):
                    used[e["item"]] = used.get(e["item"], 0) + int(e.get("size") or 0)
        n = 1
        while True:
            item = base if n == 1 else f"{base}-{n}"
            if used.get(item, 0) + (sf.size or 0) <= limit or used.get(item, 0) == 0:
                return check_identifier(item)
            n += 1

    # -- main ---------------------------------------------------------------
    def run(self, only_job: str | None = None) -> int:
        signal.signal(signal.SIGTERM, _sigterm)
        st = self.state
        if not self.ia.dry_run:
            st.ensure_control_item()
        lease = (self.deadline - time.time() + 900) if self.deadline else 12 * 3600
        st.acquire_lock(lease)
        check_bad = 0
        try:
            st.load()
            jobs = [j for j in self.cfg["jobs"] if not only_job or j["name"] == only_job]
            self.run_jobs(jobs)
            st.save()
            if (self.uploaded_now and not self.ia.dry_run and self.time_left()
                    and self.defaults["post_run_checks"]):
                check_bad = self.post_run_checks()
        except (Stop, KeyboardInterrupt) as e:
            self.interrupted = True
            self.stopping.set()
            log.warning("interrupted (%s); saving progress", e)
        finally:
            try:
                st.save()
            finally:
                st.release_lock()
        failed = sum(1 for e in st.data["files"].values() if e.get("status") == "failed"
                     and e.get("job") in {j["name"] for j in self.cfg["jobs"]}
                     and e.get("updated", "") >= self.started)
        self.stats["failed"] = failed
        log.info("done: %s", self.stats)
        return 1 if (failed or check_bad) else 0

    def run_jobs(self, jobs: list[dict]) -> None:
        """Copy every job's files through ONE worker pool, so a long single
        file in one job doesn't leave the other workers idle."""
        for job in jobs:
            if not job.get("license"):
                raise ValueError(f"job {job['name']}: 'license' is required (a URL "
                                 "to the license that lets you redistribute these files)")
        per_job: list[list[tuple[dict, SourceFile]]] = []
        for job in jobs:
            files = resolve(self.sess, job["source"])
            log.info("== job %s: %d file(s) from source", job["name"], len(files))
            per_job.append([(job, sf) for sf in files])
        # Interleave jobs round-robin: IA processes each item's write tasks one
        # at a time, so workers spread over several items go faster than
        # workers all queueing on one item.
        work_items = [p for group in zip_longest(*per_job) for p in group if p]
        log.info("%d file(s) in all; %d at a time", len(work_items),
                 int(self.defaults["workers"]))
        ckpt = min([float(j.get("checkpoint_s", 300)) for j in jobs] or [300])
        failed: list[tuple[dict, SourceFile]] = []

        def work(pair: tuple[dict, SourceFile]) -> None:
            job, sf = pair
            if not self.time_left():
                return
            try:
                outcome = self.copy_one(job, sf)
            except Exception as e:           # e.g. IA metadata unreachable
                log.error("   failed %s: %s: %s", sf.path, e.__class__.__name__, e)
                self.state.set(sf.id, job=job["name"], status="failed",
                               error=f"{e.__class__.__name__}: {e}"[:500],
                               attempts=int((self.state.entry(sf.id) or {}).get("attempts", 0)) + 1)
                outcome = "failed"
            if outcome == "failed":
                with self._mu:
                    failed.append(pair)

        self.run_pool(None, work, work_items, ckpt)

        # end-of-run retry: transient IA trouble often clears within minutes
        if failed and self.time_left():
            delay = float(self.defaults["retry_delay_s"])
            log.info("retrying %d failed file(s) in %ds", len(failed), delay)
            time.sleep(delay)
            retry, failed[:] = list(failed), []
            self.run_pool(None, work, retry, ckpt)
            self.inc("retried_ok", len(retry) - len(failed))

    # -- checks after a run -------------------------------------------------------
    def post_run_checks(self) -> int:
        """Wait for IA to finish processing this run's uploads, then verify
        them (size + MD5 vs IA) and audit them (vs the source's own hash)."""
        st = self.state
        with st.mutex:
            items = sorted({st.data["files"][sid]["item"] for sid in self.uploaded_now})
        budget = float(self.defaults["settle_wait_min"]) * 60
        if self.deadline:
            budget = min(budget, max(0, self.deadline - time.time()))
        log.info("== checking %d new upload(s): waiting up to %d min for IA to "
                 "finish processing", len(self.uploaded_now), budget // 60)
        end = time.time() + budget
        for it in items:
            self.ia.wait_settled(it, timeout=max(0, end - time.time()))
            self.forget_files(it)
        bad, waiting = self._verify_entries(self.uploaded_now)
        bad += self._audit_entries(self._unaudited())
        if waiting:
            log.info("%d file(s) still processing on IA; the next run or Sunday's "
                     "verify will check them", waiting)
        return bad

    def _unaudited(self) -> list[str]:
        with self.state.mutex:
            return [sid for sid, e in sorted(self.state.data["files"].items())
                    if e.get("status") == "verified" and not e.get("audited_at")
                    and not e.get("audit_skip")]

    # -- one file ---------------------------------------------------------------
    def copy_one(self, job: dict, sf: SourceFile) -> None:
        st = self.state
        prev = st.entry(sf.id) or {}
        item = prev.get("item") or self.pick_item(job, sf)
        key = posixpath.join(job.get("prefix", ""), sf.path).lstrip("/")
        if prev.get("key"):
            key = prev["key"]

        changed = (prev.get("fingerprint") and sf.fingerprint
                   and prev["fingerprint"] != sf.fingerprint)
        if changed and self.opt(job, "on_source_change") == "ignore":
            changed = False

        status = prev.get("status")
        if status == "darked" and not changed:
            self.inc("parked")
            return "parked"
        if status == "failed" and int(prev.get("attempts", 0)) >= self.opt(job, "max_attempts_per_file") and not changed:
            self.inc("parked")
            return "parked"

        # ground truth: what IA actually holds right now
        live = self.ia_files(item).get(key)
        if live and not changed:
            live_size = int(live.get("size", -1))
            size_ok = sf.size is None or live_size == sf.size
            if status in ("uploaded", "verified") and size_ok:
                self.inc("skipped")
                return "skipped"
            if size_ok and status not in ("uploaded", "pending"):
                # the file is on IA but the manifest lost the record (stale or
                # interrupted save): adopt it instead of re-uploading
                st.set(sf.id, job=job["name"], item=item, key=key, size=live_size,
                       md5=live.get("md5"), fingerprint=sf.fingerprint,
                       source_url=sf.url, status="uploaded", adopted=True)
                self.inc("adopted")
                log.info("adopted %s/%s (already on IA)", item, key)
                return "adopted"
        if status == "uploaded" and not live and not changed:
            # manifest says done but IA doesn't list it: maybe still in IA's queue
            if self.ia.pending_tasks(item):
                log.info("%s/%s still processing on IA; leaving it", item, key)
                self.inc("skipped")
                return "skipped"
            log.warning("%s/%s missing on IA; re-uploading", item, key)

        if not self.fits(sf.size, job):
            log.info("defer %s/%s: would not finish before the time limit", item, key)
            self.inc("deferred")
            return "deferred"
        return self.upload(job, sf, item, key, prev)

    def upload(self, job, sf: SourceFile, item: str, key: str, prev: dict) -> str:
        st = self.state
        attempts = int(prev.get("attempts", 0)) + 1
        log.info("-> %s/%s (%s)", item, key,
                 f"{sf.size / MiB:.1f} MiB" if sf.size is not None else "size unknown")
        if self.ia.dry_run:
            self.inc("uploaded")
            return "uploaded"
        meta = {"mediatype": self.opt(job, "mediatype"),
                "collection": self.opt(job, "collection"),
                "title": job.get("title") or job["name"],
                "licenseurl": job["license"],
                "description": job.get("description"),
                "subject": job.get("subject"),
                "source": job.get("source_label") or _source_label(job["source"])}
        part = int(self.opt(job, "part_size_mb")) * MiB
        src = None
        try:
            src = SourceStream(self.sess, sf.url, headers=sf.headers, size=sf.size)
            size = src.size
            headers = self.ia.item_headers(meta, size_hint=size)
            threshold = int(self.opt(job, "multipart_threshold_mb")) * MiB
            if size is not None and size < threshold:
                self.ia.put_stream(item, key, src, headers)
            else:
                try:
                    self.ia.put_multipart(item, key, src, headers, part,
                                          int(self.opt(job, "part_concurrency")))
                except MultipartUnsupported as e:
                    log.warning("multipart not available (%s); falling back", e)
                    if src.pos:
                        src.restart()
                    if size is not None:
                        self.ia.put_stream(item, key, src, headers)
                    else:
                        cap = int(self.opt(job, "max_buffer_mb")) * MiB
                        data = src.read_exact(cap + 1)
                        if len(data) > cap:
                            raise RuntimeError(
                                f"size unknown and larger than max_buffer_mb ({cap >> 20} MiB)")
                        self.ia.put_bytes(item, key, data, headers)
            if src.size is not None and src.pos != src.size:
                raise RuntimeError(f"short read: {src.pos}/{src.size} bytes")
            st.set(sf.id, job=job["name"], item=item, key=key, size=src.pos,
                   md5=src.md5_hex, fingerprint=sf.fingerprint, source_url=sf.url,
                   status="uploaded", attempts=0, error=None, uploaded_at=now_iso(),
                   audited_at=None, audit=None, audit_skip=None)
            self.forget_files(item)
            with self._mu:
                self.uploaded_now.add(sf.id)
            self.inc("uploaded")
            log.info("   ok %s (%d bytes, md5 %s)", key, src.pos, src.md5_hex)
            return "uploaded"
        except (Stop, KeyboardInterrupt):
            raise
        except Exception as e:
            msg = f"{e.__class__.__name__}: {e}"
            body = getattr(e, "body", "")
            if body:
                msg += f" | {body[:200]}"
            log.error("   failed %s: %s", key, msg)
            st.set(sf.id, job=job["name"], item=item, key=key, size=sf.size,
                   fingerprint=sf.fingerprint, source_url=sf.url, status="failed",
                   attempts=attempts, error=msg[:500])
            return "failed"
        finally:
            if src:
                src.close()

    # -- verify ---------------------------------------------------------------
    def verify(self) -> int:
        """Compare every manifest entry with IA's own size/MD5, then audit any
        file not audited yet. Detects silent corruption and items IA has
        removed ('darked') or that went missing."""
        return self._locked(self._verify_then_audit)

    def audit(self, only_job: str | None = None) -> int:
        """Re-audit every archived file against the source's published hash."""
        def go():
            with self.state.mutex:
                sids = [sid for sid, e in sorted(self.state.data["files"].items())
                        if e.get("status") in ("uploaded", "verified")
                        and (not only_job or e.get("job") == only_job)]
            return self._audit_entries(sids)
        return self._locked(go)

    def _locked(self, fn) -> int:
        signal.signal(signal.SIGTERM, _sigterm)
        st = self.state
        lease = (self.deadline - time.time() + 900) if self.deadline else 6 * 3600
        st.acquire_lock(lease)
        bad = 0
        try:
            st.load()
            bad = fn()
        except (Stop, KeyboardInterrupt) as e:
            self.interrupted = True
            self.stopping.set()
            log.warning("interrupted (%s); saving progress", e)
        finally:
            try:
                st.save()
            finally:
                st.release_lock()
        return 1 if bad else 0

    def _verify_then_audit(self) -> int:
        with self.state.mutex:
            sids = list(self.state.data["files"])
        bad, _ = self._verify_entries(sids)
        return bad + self._audit_entries(self._unaudited())

    def _verify_entries(self, sids) -> tuple[int, int]:
        st = self.state
        bad = waiting = good = 0
        items: dict[str, dict] = {}
        for sid in sorted(sids):
            e = st.entry(sid)
            if not e or e.get("status") not in ("uploaded", "verified"):
                continue
            it = e["item"]
            if it not in items:
                md = self.ia.metadata(it)
                items[it] = md
                if md.get("is_dark"):
                    log.error("ITEM DARKED (taken down): %s", it)
                elif not md.get("metadata"):
                    log.error("ITEM MISSING: %s", it)
            md = items[it]
            live = {f["name"]: f for f in md.get("files", [])}.get(e["key"])
            problem = None
            if md.get("is_dark"):
                problem = "item darked"
            elif not live:
                problem = "file missing"
            elif e.get("size") is not None and int(live.get("size", -1)) != int(e["size"]):
                problem = f"size {live.get('size')} != {e['size']}"
            elif e.get("md5") and live.get("md5") and live["md5"] != e["md5"]:
                problem = f"md5 {live['md5']} != {e['md5']}"
            if problem == "file missing" and self.ia.pending_tasks(it):
                log.info("%s/%s not listed yet: IA is still processing it", it, e["key"])
                waiting += 1
                continue
            if problem:
                bad += 1
                log.error("BAD %s/%s: %s", it, e["key"], problem)
                # darked items can't be fixed by re-uploading; everything else can
                st.set(sid, status="darked" if problem == "item darked" else "pending",
                       error=f"verify: {problem}", attempts=0)
            else:
                good += 1
                if e.get("status") != "verified":
                    st.set(sid, status="verified", verified_at=now_iso())
        log.info("verify: %d ok, %d problem(s), %d still processing on IA", good, bad, waiting)
        return bad, waiting

    def _audit_entries(self, sids) -> int:
        """Check IA's copies against the hash each source publishes:
          HF LFS files   -> SHA-256 (streams the file back from IA, stores nothing)
          HF small files -> git blob SHA-1 (also streamed back)
          Drive files    -> Drive's MD5 vs IA's MD5 (no download needed)
          plain URLs     -> no published hash; marked not checkable
        A mismatch marks the file 'pending' so the next run re-uploads it."""
        st = self.state
        counts = {"identical": 0, "different": 0, "unchecked": 0, "deferred": 0}

        def one(sid: str) -> None:
            e = st.entry(sid)
            label = f"{e['item']}/{e['key']}"
            fp = e.get("fingerprint") or ""
            kind = _hash_kind(sid, fp)
            if kind is None:
                st.set(sid, audit_skip="source publishes no hash")
                with self._mu:
                    counts["unchecked"] += 1
                return
            if kind != "md5" and not self.fits(int(e.get("size") or 0)):
                with self._mu:
                    counts["deferred"] += 1
                return
            try:
                if kind == "md5":
                    got = self.ia_files(e["item"]).get(e["key"], {}).get("md5")
                else:
                    got = self._hash_from_ia(e["item"], e["key"], kind)
            except Exception as ex:          # network trouble: try again next time
                log.error("audit error %s: %s", label, ex)
                with self._mu:
                    counts["deferred"] += 1
                return
            if got == fp:
                st.set(sid, audited_at=now_iso(), audit=f"{kind}:{fp}")
                log.info("IDENTICAL %s (%s %s)", label, kind, fp)
                with self._mu:
                    counts["identical"] += 1
            else:
                log.error("DIFFERENT %s: %s source %s, archive %s", label, kind, fp, got)
                st.set(sid, status="pending", attempts=0,
                       error=f"audit: {kind} {got} != source {fp}")
                with self._mu:
                    counts["different"] += 1

        if sids:
            log.info("== auditing %d file(s) against their source hashes", len(sids))
            self.run_pool(None, one, sids)
            log.info("audit: %(identical)d identical, %(different)d different, "
                     "%(unchecked)d not checkable, %(deferred)d left for later", counts)
        return counts["different"]

    def _hash_from_ia(self, item: str, key: str, kind: str) -> str:
        src = SourceStream(self.sess, f"{API}/download/{item}/{quote(key)}")
        log.info("  reading %s/%s back from IA (%s bytes)", item, key, src.size)
        if src.size is None:
            src.close()
            raise RuntimeError("IA did not report a size")
        h = hashlib.sha256() if kind == "sha256" else hashlib.sha1()
        if kind == "gitsha1":
            h.update(b"blob %d\0" % src.size)
        try:
            while True:
                b = src.read(1 << 20)
                if not b:
                    break
                h.update(b)
        finally:
            src.close()
        if src.pos != src.size:
            raise RuntimeError(f"short read {src.pos}/{src.size}")
        return h.hexdigest()


def _hash_kind(sid: str, fp: str) -> str | None:
    if not fp or any(c not in "0123456789abcdef" for c in fp.lower()):
        return None
    if len(fp) == 64:
        return "sha256"
    if len(fp) == 40 and sid.startswith("hf:"):
        return "gitsha1"
    if len(fp) == 32 and sid.startswith("gdrive:"):
        return "md5"
    return None


def _source_label(src: dict) -> str:
    t = src.get("type")
    if t == "hf":
        pre = {"model": "", "dataset": "datasets/", "space": "spaces/"}[src.get("repo_type", "model")]
        return f"https://huggingface.co/{pre}{src['repo']}"
    if t == "gdrive":
        return "Google Drive"
    return src.get("url") or "various URLs"
