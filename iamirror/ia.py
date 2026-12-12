"""Internet Archive client: S3-style uploads (single and multipart), the
metadata API, the task queue and the upload rate limiter."""

from __future__ import annotations

import json
import logging
import os
import re
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote

import requests

from . import http
from .source import LengthStream, SourceStream

log = logging.getLogger("iamirror")

S3 = os.environ.get("IA_S3_URL", "https://s3.us.archive.org")
API = os.environ.get("IA_API_URL", "https://archive.org")

# (connect, read). urllib3 also applies the *connect* value to each socket
# write while sending the body, so it must tolerate IA stalling mid-upload
# when its queue is busy; 30 s made parts fail repeatedly in production.
UPLOAD_TIMEOUT = (300, 900)
PART_ATTEMPTS = 15

IDENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{2,99}$")


class MultipartUnsupported(Exception):
    pass


def check_identifier(ident: str) -> str:
    if not IDENT.match(ident):
        raise ValueError(f"invalid IA identifier {ident!r}: use 3-100 chars of "
                         "letters, digits, '_', '.', '-'")
    return ident


def meta_header_value(v: str) -> str:
    # IA accepts uri(...) for any value; needed for non-ASCII and special chars.
    return f"uri({quote(str(v), safe='')})"


class IA:
    def __init__(self, sess: requests.Session, access: str | None, secret: str | None,
                 dry_run: bool = False):
        self.access, self.secret = access, secret
        self.dry_run = dry_run

    @property
    def sess(self) -> requests.Session:
        return http.thread_session()

    @property
    def auth(self) -> dict:
        if not (self.access and self.secret):
            raise RuntimeError("set IA_ACCESS and IA_SECRET (https://archive.org/account/s3.php)")
        return {"authorization": f"LOW {self.access}:{self.secret}"}

    def _url(self, item: str, key: str = "") -> str:
        return f"{S3}/{item}/{quote(key, safe='/')}" if key else f"{S3}/{item}"

    # -- reads (eventually consistent: reflect finished tasks only) ---------
    def metadata(self, item: str) -> dict:
        r = http.request(self.sess, "GET", f"{API}/metadata/{item}")
        return r.json() or {}

    def files(self, item: str) -> dict[str, dict]:
        return {f["name"]: f for f in self.metadata(item).get("files", [])}

    def download(self, item: str, key: str) -> bytes | None:
        try:
            r = http.request(self.sess, "GET", f"{API}/download/{item}/{quote(key)}",
                             attempts=4)
            return r.content
        except http.HTTPFailure as e:
            if e.status in (403, 404):
                return None
            raise

    # -- task queue ---------------------------------------------------------
    def pending_tasks(self, item: str) -> int | None:
        """Queued + running tasks for an item, or None if the API can't tell us."""
        if not (self.access and self.secret):
            return None
        try:
            r = http.request(self.sess, "GET", f"{API}/services/tasks.php",
                             params={"identifier": item, "summary": "1"},
                             headers=self.auth, attempts=3)
            s = r.json().get("value", {}).get("summary", {})
            return int(s.get("queued", 0)) + int(s.get("running", 0))
        except Exception as e:
            log.warning("task API unavailable for %s: %s", item, e)
            return None

    def wait_settled(self, item: str, timeout: float = 1800, poll: float = 15) -> bool:
        """Wait until no tasks are queued/running, so reads show the latest writes."""
        end = time.time() + timeout
        while True:
            n = self.pending_tasks(item)
            if n is None:
                return False
            if n == 0:
                return True
            if time.time() > end:
                log.warning("%s still has %d pending tasks after %ds", item, n, timeout)
                return False
            log.info("waiting for %d pending IA task(s) on %s", n, item)
            time.sleep(poll)

    # -- rate limiter ---------------------------------------------------------
    def wait_for_slot(self, item: str, max_wait: float = 3600) -> None:
        """IA throttles per account/item. Ask before uploading instead of
        hammering it and collecting 503 SlowDown."""
        if self.dry_run:
            return
        start, attempt = time.time(), 0
        while True:
            try:
                r = http.request(self.sess, "GET", f"{S3}/",
                                 params={"check_limit": "1", "accesskey": self.access,
                                         "bucket": item}, attempts=3)
                over = int(r.json().get("over_limit", 0))
            except Exception as e:
                log.warning("check_limit failed (%s); proceeding", e)
                return
            if not over:
                return
            if time.time() - start > max_wait:
                raise RuntimeError("IA upload limit did not clear within an hour")
            log.info("IA says over upload limit for %s; waiting", item)
            http.backoff(min(attempt + 3, 8))
            attempt += 1

    # -- uploads --------------------------------------------------------------
    def item_headers(self, meta: dict, size_hint: int | None = None) -> dict:
        h = {**self.auth, "x-archive-auto-make-bucket": "1",
             "x-archive-queue-derive": "0", "x-archive-keep-old-version": "1"}
        for k, v in meta.items():
            if v is None or v == "":
                continue
            vals = v if isinstance(v, list) else [v]
            for i, one in enumerate(vals, 1):
                name = f"x-archive-meta{i:02d}-{k}" if len(vals) > 1 else f"x-archive-meta-{k}"
                h[name] = meta_header_value(one)
        if size_hint:
            h["x-archive-size-hint"] = str(size_hint)
        return h

    def put_bytes(self, item: str, key: str, data: bytes, headers: dict) -> None:
        if self.dry_run:
            log.info("[dry-run] PUT %s/%s (%d bytes)", item, key, len(data))
            return
        self.wait_for_slot(item)
        http.request(self.sess, "PUT", self._url(item, key),
                     headers={**headers, "Content-Length": str(len(data))},
                     body_factory=lambda: data, timeout=UPLOAD_TIMEOUT)

    def put_stream(self, item: str, key: str, src: SourceStream, headers: dict,
                   attempts: int = 5) -> None:
        """Single PUT straight from the source. If IA fails mid-upload, the
        source is restarted from byte 0 (a PUT can't be resumed)."""
        if self.dry_run:
            log.info("[dry-run] PUT %s/%s (%s bytes, streamed)", item, key, src.size)
            return
        self.wait_for_slot(item)
        first = [True]

        def body():
            if not first[0]:
                src.restart()
            first[0] = False
            return LengthStream(src)

        http.request(self.sess, "PUT", self._url(item, key), headers=headers,
                     body_factory=body, attempts=attempts, timeout=UPLOAD_TIMEOUT)

    def put_multipart(self, item: str, key: str, src: SourceStream, headers: dict,
                      part_size: int) -> None:
        """S3 multipart: holds one part in RAM; a failed part is retried alone."""
        if self.dry_run:
            log.info("[dry-run] multipart %s/%s", item, key)
            return
        self.wait_for_slot(item)
        url = self._url(item, key)
        try:
            r = http.request(self.sess, "POST", url + "?uploads", headers=headers,
                             attempts=3)
            upload_id = _xml_find(r.text, "UploadId")
        except http.HTTPFailure as e:
            raise MultipartUnsupported(str(e)) from e
        if not upload_id:
            raise MultipartUnsupported("no UploadId in response")

        auth = self.auth
        parts: list[tuple[int, str]] = []
        try:
            n = 0
            while True:
                if n > 0:
                    src.refresh()   # don't read from a connection left idle during the last part's upload
                chunk = src.read_exact(part_size)
                if not chunk and n > 0:
                    break
                n += 1
                self.wait_for_slot(item)
                r = http.request(self.sess, "PUT",
                                 f"{url}?partNumber={n}&uploadId={quote(upload_id)}",
                                 headers={**auth, "Content-Length": str(len(chunk))},
                                 body_factory=lambda c=chunk: c,
                                 attempts=PART_ATTEMPTS, timeout=UPLOAD_TIMEOUT)
                parts.append((n, r.headers.get("ETag", "")))
                log.info("  part %d uploaded (%d MiB so far)", n, src.pos >> 20)
                if len(chunk) < part_size:
                    break
            body = "<CompleteMultipartUpload>" + "".join(
                f"<Part><PartNumber>{i}</PartNumber><ETag>{et}</ETag></Part>"
                for i, et in parts) + "</CompleteMultipartUpload>"
            r = http.request(self.sess, "POST", f"{url}?uploadId={quote(upload_id)}",
                             headers=auth, data=body.encode(), attempts=6)
            if "<Error>" in r.text:     # S3 can report failure inside a 200
                raise http.HTTPFailure(f"multipart complete failed: {r.text[:300]}")
        except BaseException:
            try:
                self.sess.delete(f"{url}?uploadId={quote(upload_id)}", headers=auth,
                                 timeout=30)
            except Exception:
                pass
            raise

    # -- item metadata writes (used for the run lock) ---------------------------
    def patch_metadata(self, item: str, patch: list[dict]) -> None:
        if self.dry_run:
            log.info("[dry-run] metadata patch %s: %s", item, patch)
            return
        r = http.request(self.sess, "POST", f"{API}/metadata/{item}",
                         data={"-target": "metadata", "-patch": json.dumps(patch),
                               "access": self.access, "secret": self.secret})
        j = r.json()
        if not j.get("success", False) and "no changes" not in str(j.get("error", "")):
            raise http.HTTPFailure(f"metadata write failed: {j}")


def _xml_find(text: str, tag: str) -> str | None:
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return None
    for el in root.iter():
        if el.tag.split("}")[-1] == tag:
            return el.text
    return None
