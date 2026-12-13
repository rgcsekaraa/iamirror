"""HTTP helpers: one session, retries with exponential backoff and jitter,
and respect for Retry-After (IA answers 503 SlowDown when you push too hard)."""

from __future__ import annotations

import email.utils
import logging
import random
import threading
import time

import requests

from . import __version__

log = logging.getLogger("iamirror")

RETRY_STATUS = {408, 429, 500, 502, 503, 504}
NETWORK_ERRORS = (requests.ConnectionError, requests.Timeout,
                  requests.exceptions.ChunkedEncodingError)


class HTTPFailure(Exception):
    def __init__(self, msg: str, status: int | None = None, body: str = ""):
        super().__init__(msg)
        self.status = status
        self.body = body


def new_session() -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = f"iamirror/{__version__}"
    return s


_local = threading.local()


def thread_session() -> requests.Session:
    """requests.Session is not thread-safe: one per worker thread."""
    s = getattr(_local, "session", None)
    if s is None:
        s = _local.session = new_session()
    return s


def _retry_after(resp: requests.Response | None) -> float | None:
    if resp is None:
        return None
    v = resp.headers.get("Retry-After")
    if not v:
        return None
    try:
        return max(0.0, float(v))
    except ValueError:
        try:
            ts = email.utils.parsedate_to_datetime(v).timestamp()
            return max(0.0, ts - time.time())
        except (TypeError, ValueError):
            return None


def backoff(attempt: int, retry_after: float | None = None,
            base: float = 2.0, cap: float = 300.0) -> None:
    if retry_after is not None:
        delay = min(cap * 2, retry_after)
    else:
        delay = min(cap, base ** attempt) * (0.5 + random.random() / 2)
    log.info("  backing off %.1fs", delay)
    time.sleep(delay)


def request(sess: requests.Session, method: str, url: str, *,
            ok: tuple[int, ...] = (200,), attempts: int = 8,
            body_factory=None, timeout=(30, 600), **kw) -> requests.Response:
    """Send a request, retrying network errors and retryable statuses.

    body_factory: called before every attempt to produce a fresh request body
    (a stream that was half-consumed by a failed attempt cannot be resent).
    """
    last: Exception | None = None
    for attempt in range(attempts):
        resp = None
        try:
            if body_factory is not None:
                kw["data"] = body_factory()
            resp = sess.request(method, url, timeout=timeout, **kw)
            if resp.status_code in ok:
                return resp
            body = resp.text[:500] if not kw.get("stream") else ""
            last = HTTPFailure(f"{method} {url} -> {resp.status_code}",
                               resp.status_code, body)
            # IA answers 409 BucketAlreadyExists to a parallel PUT while an
            # item made by another of our uploads is still being created
            creating = resp.status_code == 409 and "BucketAlreadyExists" in body
            if resp.status_code not in RETRY_STATUS and not creating:
                raise last
            log.warning("  %s %s -> %s (attempt %d/%d)", method,
                        _short(url), resp.status_code, attempt + 1, attempts)
        except NETWORK_ERRORS as e:
            last = e
            log.warning("  %s %s network error: %s (attempt %d/%d)", method,
                        _short(url), e.__class__.__name__, attempt + 1, attempts)
        if attempt + 1 < attempts:
            backoff(attempt, _retry_after(resp))
    assert last is not None
    raise last


def _short(url: str) -> str:
    return url.split("?")[0][:120]
