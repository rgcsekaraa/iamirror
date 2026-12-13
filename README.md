# iamirror

Copy files from **Hugging Face**, **Google Drive** or **any direct link** into
the **Internet Archive**, with **no local storage**: bytes stream from the source
straight to IA, and all state lives in an IA "control item".

```
 Hugging Face / Drive / URL ──stream──► iamirror (RAM only) ──stream──► archive.org item
                                              │
                                              └──► control item: manifest.json + run lock
```

## Quick start

```bash
pip install -r requirements.txt
cp jobs.example.yaml jobs.yaml          # edit identifiers, sources, licenses
export IA_ACCESS=... IA_SECRET=...      # https://archive.org/account/s3.php
python -m iamirror run jobs.yaml --dry-run   # show the plan, write nothing
python -m iamirror run jobs.yaml
```

| Command | What it does |
|---|---|
| `run` | copy everything new or changed (several files at once), retry this run's failures, then verify + audit the new uploads |
| `verify` | compare every file's size and MD5 with IA's, then audit anything not audited yet; bad files are re-uploaded by the next run |
| `audit` | re-check every archived file against the source's own published hash (HF SHA-256 / git SHA-1, Drive MD5) by streaming it back from IA |
| `status` | counts by status, plus every failed, pending or darked file |
| `unlock` | clear the run lock after a crash (it also expires on its own) |

Credentials (environment variables): `IA_ACCESS`, `IA_SECRET` (required);
`HF_TOKEN` (gated/private HF repos); `GDRIVE_API_KEY` (publicly shared Drive
files) or `GDRIVE_TOKEN` (OAuth access token, for private files).

## Running it unattended (GitHub Actions)

`.github/workflows/mirror.yml` runs `run` every 6 hours and `verify` every Sunday.
Add the credentials as repository secrets, commit your `jobs.yaml`, done. Big
backlogs are spread across runs: each run stops starting new files at 330 minutes,
saves state, and the next run continues. A failed run (upload errors, verify
problems) shows up as a red run and GitHub emails you.

## How each limitation is handled

| Limitation | Handling |
|---|---|
| **Your system stores nothing** | Source → IA streaming; only one multipart part (default 100 MiB) is ever in RAM. State is `manifest.json` in the control item. |
| **IA writes are queued, reads can be stale** | Waits for the control item's task queue to empty before reading the manifest. The manifest is only a cache: every file is checked against the target item's real file list, so a stale or lost manifest causes no duplicate uploads (files on IA are *adopted*). If IA lists the manifest but won't serve it, the run stops rather than start from empty. |
| **No conditional writes / concurrent workers** | GitHub `concurrency` group, plus a lease lock in the control item's metadata: write, wait for the write to land, read back, proceed only if we won. Leases expire, so a crash can't block things forever. |
| **Rate limits (503 SlowDown)** | Asks IA's `check_limit` before every upload and waits while over the limit; all requests retry with exponential backoff + jitter and honour `Retry-After`. |
| **Network drops on the source** | The source stream resumes with HTTP `Range` from the exact byte it reached (up to 30 times per file). |
| **Network drops on IA** | Single uploads are retried with the source restarted from byte 0; multipart uploads retry only the failed part. Aborted multipart uploads are cleaned up. |
| **Large files** | Files over `multipart_threshold_mb` upload in parts. If IA refuses multipart, falls back to a single streamed upload. |
| **Unknown size (no Content-Length)** | Multipart; if that's refused, buffers in RAM up to `max_buffer_mb` and fails cleanly above that. |
| **Silent corruption** | MD5 is computed while streaming and recorded; `verify` compares it with IA's MD5 and marks mismatches `pending` so the next run re-uploads. |
| **Upstream file changes** | Each file has a fingerprint (HF blob/LFS hash, Drive MD5, URL ETag/Last-Modified). Changed → re-uploaded; IA keeps the old copy in the item's `history/`. HF repos are pinned to one commit per run. |
| **Files that keep failing** | Attempts are counted across runs; after `max_attempts_per_file` the file is parked (shown by `status`) instead of retried forever. A source change un-parks it. |
| **Very large items** | `max_item_gb` rolls over to `<item>-2`, `<item>-3`, … |
| **Slow uploads** | IA's speed per connection is low (~1.7 MiB/s) and uneven, so uploads run in parallel two ways: `workers` files at once, across all jobs (default 4), and `part_concurrency` parts of each large file at once (default 4). The source is still read in order, so the md5 check stays valid. If IA rate-limits the account, the limiter above slows things down. |
| **Transient failures** | Every request retries; at the end of a run its failed files get one more pass after `retry_delay_s`; anything still failing is retried by later runs, up to `max_attempts_per_file`. |
| **Proving the copy is exact** | After uploading, a run waits for IA to finish processing, verifies the new files (size + MD5 vs IA) and audits them against the source's own hash (HF SHA-256/git SHA-1, Drive MD5). Mismatches are re-uploaded automatically. Plain URLs publish no hash, so they get verify only. |
| **Interrupted runs** | Checkpoints the manifest every 5 minutes and on SIGTERM / Ctrl-C; whatever is lost is re-adopted from IA's file list. |
| **Runtime limits** | `--max-runtime-min` stops starting new work, and a transfer isn't started unless it would finish in time at `assumed_mibps`; the next run continues. |
| **IA removes an item ("darked")** | `verify` reports it and marks its files `darked`. Re-uploading won't help; keep a second copy elsewhere if it matters. |
| **Content rights** | Every job needs a `license` URL, which is set as the item's `licenseurl`. Only mirror what you may redistribute: IA items are public. |

## Not handled / be aware

- **Not yet tested against the live archive.org upload API**: the test suite runs
  against a faithful fake (`tests/`). Make your first real run a small job.
  IA multipart support is the main unknown; the single-upload fallback covers it.
- Google Docs/Sheets/Slides have no file bytes and are skipped (export them first).
- Drive enforces per-file download quotas on popular files; those fail and are
  retried on later runs.
- New IA accounts can usually only upload to the `opensource` collection.

## Tests

```bash
python -m unittest -v tests.test_iamirror
```

Covers: source drop + Range resume, 503 SlowDown + rate limiter, multipart,
unknown-length sources with and without multipart, the RAM-buffer cap, skip on
re-run, adoption after a lost manifest, verify → repair, attempt counting and
parking, the run lock, the runtime budget, and the license requirement.
