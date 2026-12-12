"""The run loop: resolve sources, reconcile with IA, copy what's missing."""

from __future__ import annotations

import hashlib
import logging
import posixpath
import signal
import time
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
    "multipart_threshold_mb": 2048,  # files above this use multipart
    "max_buffer_mb": 512,            # unknown-size files without multipart support
    "max_item_gb": 0,                # 0 = no sharding; else roll over to item-2, item-3...
    "max_attempts_per_file": 5,      # across runs, then the file is parked as 'failed'
    "on_source_change": "reupload",  # or 'ignore'
}


class Stop(Exception):
    pass


def _sigterm(*_):
    raise Stop("SIGTERM")


class Runner:
    def __init__(self, cfg: dict, ia: IA, sess, max_runtime_s: float | None):
        self.cfg = cfg
        self.ia = ia
        self.sess = sess
        self.deadline = time.time() + max_runtime_s if max_runtime_s else None
        self.defaults = {**DEFAULTS, **(cfg.get("defaults") or {})}
        ctl = check_identifier(cfg["control_item"])
        self.state = State(ia, ctl, {
            "mediatype": "data", "collection": self.defaults["collection"],
            "title": f"iamirror control item ({ctl})",
            "description": "State for an iamirror pipeline. Do not edit by hand."})
        self.stats = {"uploaded": 0, "skipped": 0, "adopted": 0, "failed": 0, "parked": 0}
        self._files_cache: dict[str, dict] = {}

    # -- helpers ----------------------------------------------------------
    def opt(self, job: dict, key: str):
        return job.get(key, self.defaults[key])

    def time_left(self) -> bool:
        return self.deadline is None or time.time() < self.deadline

    def ia_files(self, item: str, refresh: bool = False) -> dict:
        if refresh or item not in self._files_cache:
            self._files_cache[item] = self.ia.files(item)
        return self._files_cache[item]

    def pick_item(self, job: dict, sf: SourceFile) -> str:
        base = check_identifier(job["item"])
        limit = float(self.opt(job, "max_item_gb")) * (1 << 30)
        if not limit:
            return base
        used: dict[str, int] = {}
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
        try:
            st.load()
            for job in self.cfg["jobs"]:
                if only_job and job["name"] != only_job:
                    continue
                if not self.time_left():
                    log.info("runtime budget used; stopping (next run continues)")
                    break
                self.run_job(job)
        except (Stop, KeyboardInterrupt) as e:
            log.warning("interrupted (%s); saving progress", e)
        finally:
            try:
                st.save()
            finally:
                st.release_lock()
        log.info("done: %s", self.stats)
        return 1 if self.stats["failed"] else 0

    def run_job(self, job: dict) -> None:
        name = job["name"]
        if not job.get("license"):
            raise ValueError(f"job {name}: 'license' is required (a URL to the "
                             "license that lets you redistribute these files)")
        log.info("== job %s", name)
        files = resolve(self.sess, job["source"])
        log.info("%d file(s) from source", len(files))
        for sf in files:
            if not self.time_left():
                log.info("runtime budget used; stopping (next run continues)")
                return
            self.copy_one(job, sf)
            self.state.maybe_checkpoint(every_s=float(job.get("checkpoint_s", 300)))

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
            self.stats["parked"] += 1
            return
        if status == "failed" and int(prev.get("attempts", 0)) >= self.opt(job, "max_attempts_per_file") and not changed:
            self.stats["parked"] += 1
            return

        # ground truth: what IA actually holds right now
        live = self.ia_files(item).get(key)
        if live and not changed:
            live_size = int(live.get("size", -1))
            size_ok = sf.size is None or live_size == sf.size
            if status in ("uploaded", "verified") and size_ok:
                self.stats["skipped"] += 1
                return
            if size_ok and status not in ("uploaded", "pending"):
                # the file is on IA but the manifest lost the record (stale or
                # interrupted save): adopt it instead of re-uploading
                st.set(sf.id, job=job["name"], item=item, key=key, size=live_size,
                       md5=live.get("md5"), fingerprint=sf.fingerprint,
                       source_url=sf.url, status="uploaded", adopted=True)
                self.stats["adopted"] += 1
                log.info("adopted %s/%s (already on IA)", item, key)
                return
        if status == "uploaded" and not live and not changed:
            # manifest says done but IA doesn't list it: maybe still in IA's queue
            if self.ia.pending_tasks(item):
                log.info("%s/%s still processing on IA; leaving it", item, key)
                self.stats["skipped"] += 1
                return
            log.warning("%s/%s missing on IA; re-uploading", item, key)

        self.upload(job, sf, item, key, prev)

    def upload(self, job, sf: SourceFile, item: str, key: str, prev: dict) -> None:
        st = self.state
        attempts = int(prev.get("attempts", 0)) + 1
        log.info("-> %s/%s (%s)", item, key,
                 f"{sf.size / MiB:.1f} MiB" if sf.size is not None else "size unknown")
        if self.ia.dry_run:
            self.stats["uploaded"] += 1
            return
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
                    self.ia.put_multipart(item, key, src, headers, part)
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
                   status="uploaded", attempts=0, error=None, uploaded_at=now_iso())
            self._files_cache.pop(item, None)
            self.stats["uploaded"] += 1
            log.info("   ok (%d bytes, md5 %s)", src.pos, src.md5_hex)
        except (Stop, KeyboardInterrupt):
            raise
        except Exception as e:
            msg = f"{e.__class__.__name__}: {e}"
            body = getattr(e, "body", "")
            if body:
                msg += f" | {body[:200]}"
            log.error("   failed: %s", msg)
            st.set(sf.id, job=job["name"], item=item, key=key, size=sf.size,
                   fingerprint=sf.fingerprint, source_url=sf.url, status="failed",
                   attempts=attempts, error=msg[:500])
            self.stats["failed"] += 1
        finally:
            if src:
                src.close()

    # -- verify ---------------------------------------------------------------
    def verify(self) -> int:
        """Compare every manifest entry with IA's own size/MD5. Detects silent
        corruption and items IA has removed ('darked') or that went missing."""
        st = self.state
        st.acquire_lock(3 * 3600)
        bad = waiting = 0
        try:
            st.load()
            items: dict[str, dict] = {}
            for sid, e in sorted(st.data["files"].items()):
                if e.get("status") not in ("uploaded", "verified"):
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
                elif e.get("status") != "verified":
                    st.set(sid, status="verified", verified_at=now_iso())
        finally:
            try:
                st.save()
            finally:
                st.release_lock()
        log.info("verify: %d problem(s), %d still processing on IA", bad, waiting)
        return 1 if bad else 0

    # -- audit ----------------------------------------------------------------
    def audit(self, only_job: str | None = None) -> int:
        """Prove the archived copies equal the source's own published hashes.

        verify proves IA holds the bytes we streamed; audit closes the last gap
        by checking IA's copy against the hash the *source* publishes:
          HF LFS files   -> SHA-256 (streams the file back from IA, stores nothing)
          HF small files -> git blob SHA-1 (also streamed back)
          Drive files    -> Drive's MD5 vs IA's MD5 (no download needed)
          plain URLs     -> no published hash; reported as not checkable
        Read-only: takes no lock and changes no state."""
        self.state.load()
        ok = bad = skipped = 0
        for job in self.cfg["jobs"]:
            if only_job and job["name"] != only_job:
                continue
            current = {sf.id: sf for sf in resolve(self.sess, job["source"])}
            for sid, e in sorted(self.state.data["files"].items()):
                if e.get("job") != job["name"] or e.get("status") not in ("uploaded", "verified"):
                    continue
                label = f"{e['item']}/{e['key']}"
                fp = e.get("fingerprint") or ""
                sf = current.get(sid)
                if sf and sf.fingerprint and sf.fingerprint != fp:
                    log.warning("SKIP %s: source changed since it was archived", label)
                    skipped += 1
                    continue
                kind = _hash_kind(sid, fp)
                if kind is None:
                    log.info("SKIP %s: source publishes no hash", label)
                    skipped += 1
                    continue
                try:
                    if kind == "md5":
                        got = self.ia_files(e["item"]).get(e["key"], {}).get("md5")
                    else:
                        got = self._hash_from_ia(e["item"], e["key"], kind)
                except Exception as ex:
                    log.error("ERROR %s: %s", label, ex)
                    bad += 1
                    continue
                if got == fp:
                    ok += 1
                    log.info("IDENTICAL %s (%s %s)", label, kind, fp)
                else:
                    bad += 1
                    log.error("DIFFERENT %s: %s source %s, archive %s", label, kind, fp, got)
        log.info("audit: %d identical, %d different/error, %d not checkable", ok, bad, skipped)
        return 1 if bad else 0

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
