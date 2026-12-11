"""Turn a job's `source:` block into a list of concrete files to copy.

Each SourceFile has a stable `id` (the manifest key) and a `fingerprint`
that changes when the upstream file changes, so updated files can be
re-archived and unchanged ones skipped.
"""

from __future__ import annotations

import fnmatch
import logging
import os
import posixpath
import re
from dataclasses import dataclass, field
from urllib.parse import quote, unquote, urlparse

import requests

from . import http

log = logging.getLogger("iamirror")

HF = os.environ.get("HF_ENDPOINT", "https://huggingface.co")
GDRIVE_API = "https://www.googleapis.com/drive/v3"


@dataclass
class SourceFile:
    id: str                    # stable manifest key
    url: str                   # where to GET the bytes
    path: str                  # relative path to use inside the IA item
    size: int | None = None
    fingerprint: str | None = None
    headers: dict = field(default_factory=dict)


def resolve(sess: requests.Session, source: dict) -> list[SourceFile]:
    kind = source.get("type")
    if kind == "hf":
        files = _hf(sess, source)
    elif kind == "gdrive":
        files = _gdrive(sess, source)
    elif kind == "url":
        files = _url(sess, source)
    else:
        raise ValueError(f"unknown source type: {kind!r}")
    inc, exc = source.get("include"), source.get("exclude")
    if inc:
        files = [f for f in files if any(fnmatch.fnmatch(f.path, p) for p in inc)]
    if exc:
        files = [f for f in files if not any(fnmatch.fnmatch(f.path, p) for p in exc)]
    return files


# -- Hugging Face ------------------------------------------------------------
def _hf(sess, src) -> list[SourceFile]:
    repo = src["repo"]
    rtype = src.get("repo_type", "model")
    if rtype not in ("model", "dataset", "space"):
        raise ValueError("repo_type must be model, dataset or space")
    rev = src.get("revision", "main")
    headers = {}
    token = os.environ.get("HF_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    api = f"{HF}/api/{rtype}s/{repo}"

    # Pin the branch to one commit so every file comes from the same snapshot.
    r = http.request(sess, "GET", f"{api}/revision/{quote(rev, safe='')}",
                     headers=headers)
    sha = r.json()["sha"]
    log.info("hf %s %s @ %s -> %s", rtype, repo, rev, sha[:12])

    prefix = {"model": "", "dataset": "datasets/", "space": "spaces/"}[rtype]
    out: list[SourceFile] = []
    url = f"{api}/tree/{sha}?recursive=true"
    while url:
        r = http.request(sess, "GET", url, headers=headers)
        for e in r.json():
            if e.get("type") != "file":
                continue
            lfs = e.get("lfs") or {}
            out.append(SourceFile(
                id=f"hf:{rtype}:{repo}:{e['path']}",
                url=f"{HF}/{prefix}{repo}/resolve/{sha}/{quote(e['path'])}",
                path=e["path"],
                size=e.get("size"),
                fingerprint=lfs.get("oid") or e.get("oid"),
                headers=dict(headers),
            ))
        url = r.links.get("next", {}).get("url")
    return out


# -- Google Drive ------------------------------------------------------------
_DRIVE_ID = [re.compile(p) for p in (r"/folders/([\w-]{10,})", r"/d/([\w-]{10,})",
                                      r"[?&]id=([\w-]{10,})", r"^([\w-]{10,})$")]
FOLDER = "application/vnd.google-apps.folder"


def drive_id(s: str) -> str:
    for rx in _DRIVE_ID:
        m = rx.search(s)
        if m:
            return m.group(1)
    raise ValueError(f"cannot find a Google Drive id in {s!r}")


def _drive_auth() -> tuple[dict, dict]:
    token, key = os.environ.get("GDRIVE_TOKEN"), os.environ.get("GDRIVE_API_KEY")
    if token:
        return {"Authorization": f"Bearer {token}"}, {}
    if key:
        return {}, {"key": key}
    raise RuntimeError("Google Drive needs GDRIVE_API_KEY (public files) "
                       "or GDRIVE_TOKEN (OAuth access token)")


def _gdrive(sess, src) -> list[SourceFile]:
    headers, params = _drive_auth()
    common = {"supportsAllDrives": "true", **params}
    fields = "id,name,mimeType,size,md5Checksum,modifiedTime"
    root = http.request(sess, "GET", f"{GDRIVE_API}/files/{drive_id(src['id'])}",
                        headers=headers, params={**common, "fields": fields}).json()

    out: list[SourceFile] = []

    def add(f, path):
        if f["mimeType"].startswith("application/vnd.google-apps."):
            log.warning("skip %s: Google-native %s has no file bytes", path, f["mimeType"])
            return
        out.append(SourceFile(
            id=f"gdrive:{f['id']}",
            url=f"{GDRIVE_API}/files/{f['id']}?alt=media&"
                + "&".join(f"{k}={quote(v)}" for k, v in common.items()),
            path=path,
            size=int(f["size"]) if "size" in f else None,
            fingerprint=f.get("md5Checksum") or f.get("modifiedTime"),
            headers=dict(headers),
        ))

    def walk(folder_id, base):
        token = None
        while True:
            p = {**common, "q": f"'{folder_id}' in parents and trashed=false",
                 "fields": f"nextPageToken,files({fields})", "pageSize": "1000",
                 "includeItemsFromAllDrives": "true"}
            if token:
                p["pageToken"] = token
            r = http.request(sess, "GET", f"{GDRIVE_API}/files", headers=headers,
                             params=p).json()
            for f in r.get("files", []):
                path = posixpath.join(base, f["name"]) if base else f["name"]
                walk(f["id"], path) if f["mimeType"] == FOLDER else add(f, path)
            token = r.get("nextPageToken")
            if not token:
                return

    if root["mimeType"] == FOLDER:
        walk(root["id"], "")
    else:
        add(root, src.get("name") or root["name"])
    return out


# -- Direct URL --------------------------------------------------------------
def _url(sess, src) -> list[SourceFile]:
    urls = src.get("urls") or [src["url"]]
    out = []
    for u in urls:
        name, size, fp = None, None, None
        try:
            r = http.request(sess, "HEAD", u, allow_redirects=True, attempts=3,
                             headers={"Accept-Encoding": "identity"})
            cl = r.headers.get("Content-Length")
            size = int(cl) if cl and cl.isdigit() else None
            fp = r.headers.get("ETag") or r.headers.get("Last-Modified")
            if fp is None and size is not None:
                fp = f"size:{size}"
            m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)', r.headers.get("Content-Disposition", ""))
            if m:
                name = unquote(m.group(1))
        except Exception as e:      # some servers reject HEAD; GET still works
            log.warning("HEAD %s failed (%s); continuing without fingerprint", u, e)
        if len(urls) == 1 and src.get("name"):
            name = src["name"]
        name = name or posixpath.basename(unquote(urlparse(u).path)) or "download"
        out.append(SourceFile(id=f"url:{u}", url=u, path=name, size=size,
                              fingerprint=fp, headers=dict(src.get("headers") or {})))
    return out
