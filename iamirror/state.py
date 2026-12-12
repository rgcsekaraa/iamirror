"""All persistent state lives in the IA control item:

  manifest.json      what was copied where, sizes, MD5s, fingerprints, errors
  item metadata      `iamirror_lock` lease, so two workers never run at once

IA writes are queued tasks, so a read straight after a write can be stale.
We deal with it three ways:
  1. wait for the control item's task queue to empty before reading
  2. if IA lists manifest.json but serves nothing, stop instead of
     starting over with an empty manifest (old copies stay in history/)
  3. the manifest is only a cache: before trusting it, every entry is checked
     against the target item's real file list (the ground truth)
"""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
import uuid
from datetime import datetime, timezone

from .ia import IA

log = logging.getLogger("iamirror")

MANIFEST = "manifest.json"
LOCK_FIELD = "iamirror_lock"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class LockHeld(Exception):
    pass


class State:
    def __init__(self, ia: IA, control_item: str, control_meta: dict):
        self.ia = ia
        self.item = control_item
        self.control_meta = control_meta
        self.data: dict = {"version": 1, "generation": 0, "files": {}}
        self.dirty = False
        self.last_save = time.time()
        self.mutex = threading.RLock()     # upload workers share this state
        self.run_id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"

    # -- manifest -----------------------------------------------------------
    def load(self) -> None:
        settled = self.ia.wait_settled(self.item)
        if not settled:
            log.warning("could not confirm the control item is settled; "
                        "manifest may be stale (entries are re-checked against IA)")
        if MANIFEST not in self.ia.files(self.item):
            log.info("no manifest yet in %s; starting fresh", self.item)
            return
        raw = self.ia.download(self.item, MANIFEST)
        if raw is None:
            raise RuntimeError(f"{self.item}/{MANIFEST} exists but could not be "
                               "read; refusing to start from an empty manifest")
        try:
            self.data = json.loads(raw)
        except json.JSONDecodeError:
            # never silently start over: the history/ copy can be restored by hand
            raise RuntimeError(f"{self.item}/{MANIFEST} is corrupt; restore it from "
                               f"https://archive.org/download/{self.item}/history/")
        self.data.setdefault("files", {})
        log.info("manifest generation %s, %d entries", self.data.get("generation"),
                 len(self.data["files"]))

    def entry(self, sid: str) -> dict | None:
        with self.mutex:
            e = self.data["files"].get(sid)
            return dict(e) if e is not None else None

    def set(self, sid: str, **fields) -> None:
        with self.mutex:
            e = self.data["files"].setdefault(sid, {})
            e.update(fields)
            e["updated"] = now_iso()
            self.dirty = True

    def save(self, force: bool = False) -> None:
        with self.mutex:
            if not (self.dirty or force):
                return
            self.data["generation"] = int(self.data.get("generation", 0)) + 1
            self.data["updated"] = now_iso()
            self.data["run_id"] = self.run_id
            body = json.dumps(self.data, indent=1, sort_keys=True).encode()
            self.dirty = False
        try:
            self.ia.put_bytes(self.item, MANIFEST, body,
                              self.ia.item_headers(self.control_meta))
        except BaseException:
            self.dirty = True          # keep the changes for the next save
            raise
        self.last_save = time.time()
        log.info("manifest saved (generation %s)", self.data["generation"])

    def maybe_checkpoint(self, every_s: float) -> None:
        if self.dirty and time.time() - self.last_save >= every_s:
            self.save()

    # -- control item & lock ------------------------------------------------------
    def ensure_control_item(self) -> None:
        if self.ia.metadata(self.item).get("metadata"):
            return
        log.info("creating control item %s", self.item)
        self.save(force=True)
        if not self.ia.wait_settled(self.item, timeout=900):
            # without the task API we poll metadata instead
            for _ in range(60):
                if self.ia.metadata(self.item).get("metadata"):
                    return
                time.sleep(10)
            raise RuntimeError(f"control item {self.item} did not appear")

    def _read_lock(self) -> tuple[str, float] | None:
        v = self.ia.metadata(self.item).get("metadata", {}).get(LOCK_FIELD)
        if not v or "|" not in v:
            return None
        rid, exp = v.rsplit("|", 1)
        try:
            return rid, float(exp)
        except ValueError:
            return None

    # How long to wait for IA to apply our own lock write. IA's task queue can
    # be backed up for many minutes; GitHub's concurrency group is the primary
    # guarantee, so if the write is merely slow we continue rather than fail.
    LOCK_CONFIRM_S = 1800

    def acquire_lock(self, lease_s: float) -> None:
        """Best-effort lease. IA has no compare-and-swap, so: write our id,
        wait for the write to land, read back and make sure nobody else won."""
        if self.ia.dry_run:
            return
        self.ia.wait_settled(self.item)
        cur = self._read_lock()
        if cur and cur[0] != self.run_id and cur[1] > time.time():
            raise LockHeld(f"another run ({cur[0]}) holds the lock until "
                           f"{datetime.fromtimestamp(cur[1], timezone.utc):%Y-%m-%d %H:%M}Z")
        self.lock_expiry = time.time() + lease_s
        self._write_lock(f"{self.run_id}|{self.lock_expiry:.0f}", exists=cur is not None)
        self.lock_written = True
        deadline = time.time() + self.LOCK_CONFIRM_S
        while True:
            got = self._read_lock()
            if got and got[0] == self.run_id:
                log.info("lock acquired (%s)", self.run_id)
                return
            if got and got[1] > time.time():
                raise LockHeld(f"lost the lock race to {got[0]}")
            if time.time() >= deadline:
                log.warning("IA has not applied the lock write after %ds (its task "
                            "queue is busy); continuing without confirmation",
                            self.LOCK_CONFIRM_S)
                return
            log.info("waiting for IA to apply the lock write")
            time.sleep(20)

    def release_lock(self) -> None:
        if self.ia.dry_run:
            return
        try:
            cur = self._read_lock()
            if cur and cur[0] == self.run_id:
                self.ia.patch_metadata(self.item, [{"op": "remove", "path": f"/{LOCK_FIELD}"}])
                log.info("lock released")
            elif getattr(self, "lock_written", False):
                log.warning("our lock write is still in IA's queue; it will expire "
                            "on its own at %s", datetime.fromtimestamp(
                                self.lock_expiry, timezone.utc).strftime("%H:%M UTC"))
        except Exception as e:
            log.warning("could not release lock (it expires on its own): %s", e)

    def force_unlock(self) -> None:
        if self._read_lock():
            self.ia.patch_metadata(self.item, [{"op": "remove", "path": f"/{LOCK_FIELD}"}])

    def _write_lock(self, value: str, exists: bool) -> None:
        op = "replace" if exists or LOCK_FIELD in self.ia.metadata(self.item).get("metadata", {}) else "add"
        self.ia.patch_metadata(self.item, [{"op": op, "path": f"/{LOCK_FIELD}", "value": value}])
