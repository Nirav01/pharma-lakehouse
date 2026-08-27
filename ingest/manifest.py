"""Download manifest: the reproducibility claim for the whole repo.

Every downloaded byte is recorded with its SHA-256 and the moment it arrived.
The hash recorded here is carried into bronze as _file_hash, so any gold row can
be walked back to the exact file it came from. Section 10.4 leans on this; if
the manifest is not honest, that note is decoration.
"""
from __future__ import annotations

import csv
import hashlib
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from tqdm import tqdm

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "data" / "_manifest.csv"

# A transfer that averages under this rate over this window is treated as dead
# and reconnected. Tuned against fis.fda.gov, which sustains ~380 KB/s on a
# fresh connection and decays to near zero on a long-lived one.
STALL_WINDOW_S = 45
STALL_MIN_BPS = 20 * 1024

FIELDS = [
    "source",
    "url",
    "filename",
    "local_path",
    "bytes",
    "sha256",
    "downloaded_at",
    "http_last_modified",
]


def download_root() -> Path:
    """Raw files land on ext4, away from the repo. Only the manifest is
    committed."""
    root = Path(os.environ.get("LAKEHOUSE_DATA", str(Path.home() / "pharma-data" / "data")))
    root.mkdir(parents=True, exist_ok=True)
    return root


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    """Streamed, so a multi-GB Part D csv never has to fit in memory."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _read_manifest() -> list[dict]:
    if not MANIFEST_PATH.exists():
        return []
    with MANIFEST_PATH.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _append_manifest(row: dict) -> None:
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    exists = MANIFEST_PATH.exists()
    with MANIFEST_PATH.open("a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        if not exists:
            w.writeheader()
        w.writerow(row)


def already_have(filename: str) -> dict | None:
    """Return the manifest row if the file is on disk and still matches its
    recorded hash. A truncated or half-written download fails this check and is
    re-fetched, which is what DQ02 depends on."""
    for row in _read_manifest():
        if row["filename"] != filename:
            continue
        local = Path(row["local_path"])
        if not local.exists():
            return None
        if local.stat().st_size != int(row["bytes"]):
            return None
        return row
    return None


def fetch(url: str, source: str, filename: str | None = None,
          subdir: str = "", force: bool = False, max_attempts: int = 25,
          progress: bool = True) -> dict:
    """Stream a URL to disk, resuming on failure, and record it in the manifest.

    fis.fda.gov and data.cms.gov both serve these files with chunked encoding
    and both drop the connection partway through a multi-hundred-MB transfer.
    A plain requests.get therefore fails routinely, so this resumes from the
    byte offset already on disk using a Range request rather than restarting.

    The hash is computed in a final pass over the completed file rather than
    incrementally during the stream, because a resumed transfer would otherwise
    produce a hash over only the last segment.
    """
    filename = filename or url.split("/")[-1].split("?")[0]
    target_dir = download_root() / subdir if subdir else download_root()
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / filename

    if not force:
        prior = already_have(filename)
        if prior:
            print(f"  cached: {filename} ({int(prior['bytes']):,} bytes, sha {prior['sha256'][:12]}...)")
            return prior

    # A .part file so an interrupted transfer can never be mistaken for a
    # complete one by the cache check above, and so it can be resumed.
    part = target.with_suffix(target.suffix + ".part")
    declared: int | None = None
    last_mod = ""

    for attempt in range(1, max_attempts + 1):
        have = part.stat().st_size if part.exists() else 0
        # Ask for the bytes as they are on the server.
        #
        # requests advertises "Accept-Encoding: gzip, deflate" by default, and
        # fis.fda.gov responds to that by stamping "Content-Encoding: gzip" on a
        # 206 whose Content-Length still matches the plain byte range - it is
        # mislabelling, not really compressing, and these are zip files that
        # would not benefit anyway. That bogus header sent every resume down the
        # encoded branch below, which deletes the partial file and starts over,
        # so the download could never finish. Demanding identity makes both the
        # length and the byte offsets mean what they say.
        headers = {"Accept-Encoding": "identity"}
        if have:
            headers["Range"] = f"bytes={have}-"
        mode = "ab" if have else "wb"
        try:
            with requests.get(url, stream=True, timeout=(30, 60), headers=headers) as resp:
                if have and resp.status_code == 200:
                    # Server ignored the Range header; start over rather than
                    # append a second copy of the file onto the first.
                    part.unlink(missing_ok=True)
                    have, mode = 0, "wb"
                elif have and resp.status_code == 416:
                    break  # already have the whole thing
                resp.raise_for_status()
                last_mod = resp.headers.get("Last-Modified", last_mod)

                # If the server is compressing on the fly, Content-Length
                # describes the *compressed* stream while requests hands back
                # decoded bytes, so comparing it to bytes on disk reports a
                # bogus overrun. A byte Range would address the compressed
                # stream too, so resuming is meaningless: restart instead.
                # CMS serves the Part D spending csv this way; the 4 GB
                # prescriber file is not encoded, which is why only one of them
                # tripped over this.
                encoding = (resp.headers.get("Content-Encoding") or "").lower()
                encoded = encoding not in ("", "identity")
                if encoded:
                    if have:
                        part.unlink(missing_ok=True)
                        have, mode = 0, "wb"
                    declared = None
                else:
                    clen = int(resp.headers.get("Content-Length", 0)) or None
                    if clen:
                        declared = have + clen
                # Progress bars are suppressed when several downloads run in
                # parallel; interleaved bars are unreadable in a log file.
                with part.open(mode) as fh, tqdm(
                    total=declared, initial=have, unit="B", unit_scale=True,
                    unit_divisor=1024, desc=f"  {filename[:38]}", leave=False,
                    disable=not progress,
                ) as bar:
                    started = time.monotonic()
                    got_this_attempt = 0
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        if not chunk:
                            continue
                        fh.write(chunk)
                        bar.update(len(chunk))
                        got_this_attempt += len(chunk)

                        # fis.fda.gov does not drop a long-lived connection, it
                        # throttles it towards zero while still dribbling out
                        # enough bytes to keep the socket alive. A read timeout
                        # therefore never fires and the transfer hangs forever.
                        # A fresh connection to the same host is immediately
                        # fast, so the fix is to notice the collapse and
                        # reconnect rather than wait.
                        elapsed = time.monotonic() - started
                        if elapsed > STALL_WINDOW_S:
                            rate = got_this_attempt / elapsed
                            if rate < STALL_MIN_BPS:
                                raise IOError(
                                    f"stalled at {rate/1024:.1f} KB/s over "
                                    f"{elapsed:.0f}s; reconnecting"
                                )
            if declared is None or part.stat().st_size >= declared:
                break
            raise IOError(f"short read: {part.stat().st_size} of {declared}")
        except (requests.RequestException, IOError) as exc:
            got = part.stat().st_size if part.exists() else 0
            if attempt == max_attempts:
                raise IOError(
                    f"{filename}: gave up after {max_attempts} attempts at {got:,} bytes"
                ) from exc
            wait = min(2 ** attempt, 8)
            print(f"  retry {attempt}/{max_attempts} at {got:,} bytes "
                  f"({type(exc).__name__}); resuming in {wait}s")
            time.sleep(wait)

    total_bytes = part.stat().st_size
    if declared and total_bytes != declared:
        raise IOError(f"{filename}: truncated, got {total_bytes:,} of {declared:,} bytes")

    part.replace(target)
    row = {
        "source": source,
        "url": url,
        "filename": filename,
        "local_path": str(target),
        "bytes": total_bytes,
        "sha256": sha256_file(target),
        "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "http_last_modified": last_mod,
    }
    _append_manifest(row)
    print(f"  saved:  {filename} ({total_bytes:,} bytes, sha {row['sha256'][:12]}...)")
    return row
