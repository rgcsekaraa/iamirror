"""A file-like reader over HTTP that survives connection drops.

If the connection breaks mid-file, it reopens with `Range: bytes=<pos>-` and
carries on, so a 50 GB download doesn't restart from zero. It also computes
MD5 on the fly, so the upload can be checked against IA's own checksum later
without ever storing the file.
"""

from __future__ import annotations

import hashlib
import logging
import socket

import requests
import urllib3

from . import http

log = logging.getLogger("iamirror")

READ_ERRORS = (urllib3.exceptions.HTTPError, requests.RequestException,
               socket.timeout, ConnectionError, OSError)


class SourceError(Exception):
    pass


class SourceStream:
    def __init__(self, sess: requests.Session, url: str,
                 headers: dict | None = None, size: int | None = None,
                 max_resumes: int = 30):
        self.sess = sess
        self.url = url
        self.headers = dict(headers or {})
        # identity: we want the exact bytes, not a gzip-transcoded body
        self.headers["Accept-Encoding"] = "identity"
        self.size = size
        self.max_resumes = max_resumes
        self.resumes = 0
        self.resp: requests.Response | None = None
        self.ranges_ok = False
        self._start()

    # -- lifecycle -----------------------------------------------------------
    def _start(self) -> None:
        self.pos = 0
        self.md5 = hashlib.md5()
        self._open()

    def _open(self) -> None:
        self.close()
        h = dict(self.headers)
        if self.pos:
            h["Range"] = f"bytes={self.pos}-"
        r = http.request(self.sess, "GET", self.url, headers=h, stream=True,
                         ok=(200, 206))
        if self.pos:
            if r.status_code != 206:
                r.close()
                raise SourceError("source dropped mid-file and does not "
                                  "support Range resume")
        else:
            cl = r.headers.get("Content-Length")
            if cl is not None and r.headers.get("Content-Encoding", "identity") == "identity":
                n = int(cl)
                if self.size is not None and n != self.size:
                    log.warning("  size changed: listed %s, served %s", self.size, n)
                self.size = n
            self.ranges_ok = r.headers.get("Accept-Ranges", "").lower() == "bytes"
        r.raw.decode_content = False
        self.resp = r

    def refresh(self) -> None:
        """Reopen at the current byte if the server supports Range. Used
        between multipart parts: a connection that sat idle while a part was
        uploading is often closed by the source's CDN. Not counted as a resume."""
        if self.ranges_ok and self.pos and (self.size is None or self.pos < self.size):
            self._open()

    def restart(self) -> None:
        """Start over from byte 0 (used when a whole single PUT must be retried)."""
        log.info("  restarting source from byte 0")
        self._start()

    def close(self) -> None:
        if self.resp is not None:
            self.resp.close()
            self.resp = None

    # -- file-like -----------------------------------------------------------
    def read(self, n: int = -1) -> bytes:
        if n is None or n < 0:
            n = 1 << 20
        while True:
            try:
                data = self.resp.raw.read(n)
            except READ_ERRORS as e:
                self._resume(f"read error: {e.__class__.__name__}")
                continue
            if not data and self.size is not None and self.pos < self.size:
                self._resume(f"early EOF at {self.pos}/{self.size}")
                continue
            if data:
                self.pos += len(data)
                self.md5.update(data)
            return data

    def read_exact(self, n: int) -> bytes:
        """Read up to n bytes, stopping early only at EOF."""
        chunks, got = [], 0
        while got < n:
            b = self.read(min(n - got, 1 << 20))
            if not b:
                break
            chunks.append(b)
            got += len(b)
        return b"".join(chunks)

    def _resume(self, why: str) -> None:
        self.resumes += 1
        if self.resumes > self.max_resumes:
            raise SourceError(f"too many resumes ({why})")
        if not self.ranges_ok and self.pos:
            raise SourceError(f"{why}; server does not support Range")
        log.warning("  source %s, resuming at byte %d (%d/%d)", why, self.pos,
                    self.resumes, self.max_resumes)
        http.backoff(min(self.resumes, 5))
        self._open()

    @property
    def md5_hex(self) -> str:
        return self.md5.hexdigest()


class LengthStream:
    """Wraps SourceStream for `requests`: a __len__ makes requests send
    Content-Length (IA's S3 API needs it) instead of chunked encoding."""

    def __init__(self, src: SourceStream):
        self.src = src

    def read(self, n: int = -1) -> bytes:
        return self.src.read(n)

    def __len__(self) -> int:
        return self.src.size or 0
