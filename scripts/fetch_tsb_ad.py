"""Fetch the TSB-AD benchmark corpora into Datasets/.

TSB-AD is the labelled half of the data plan: the live solar feed proves the pipeline runs
on genuinely unseen data, and these corpora are where precision and recall can actually be
computed. Two tracks:

  M -- the multivariate track (200 series, ~515 MB compressed, 1.6 GB extracted). The
       platform's own benchmark (ADR-013), and the pipeline-fault track's second dataset.
  U -- the univariate track (870 series, ~73 MB compressed). The pipeline-fault track's
       primary dataset.

Both are git-ignored and fetched on demand rather than vendored. Alongside each track the
benchmark's own split lists are fetched (`Datasets/TSB-AD-File_List/`) -- TSB-AD publishes
a Tuning and an Eva split, and any hyperparameter chosen for the pipeline-fault experiments
is chosen on Tuning only. The lists are pinned to the TSB-AD commit they are read from,
recorded in `Datasets/TSB-AD-File_List/SOURCE.json`.

Resumable: a partial download is continued with a Range request rather than restarted.

    python scripts/fetch_tsb_ad.py                 # track M, as before
    python scripts/fetch_tsb_ad.py --track U
    python scripts/fetch_tsb_ad.py --track U --check
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

DATASETS_DIR = Path(__file__).resolve().parents[1] / "Datasets"
TRACK_URL = "https://www.thedatum.org/datasets/TSB-AD-{track}.zip"
FILE_LIST_DIR = DATASETS_DIR / "TSB-AD-File_List"
FILE_LIST_REPO = "TheDatumOrg/TSB-AD"
FILE_LISTS = {
    "M": ["TSB-AD-M.csv", "TSB-AD-M-Tuning.csv", "TSB-AD-M-Eva.csv"],
    "U": ["TSB-AD-U.csv", "TSB-AD-U-Tuning.csv", "TSB-AD-U-Eva.csv", "TSB-AD-U-Eva-Full.csv"],
}


def _human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if abs(n) < 1024.0:
            return f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n:.1f} TB"


def download(url: str, dest: Path, chunk: int = 1 << 20) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    existing = dest.stat().st_size if dest.exists() else 0

    request = urllib.request.Request(url, headers={"User-Agent": "vigil-benchmark-fetch/0.1"})
    if existing:
        request.add_header("Range", f"bytes={existing}-")
        print(f"resuming from {_human(existing)}", flush=True)

    with urllib.request.urlopen(request, timeout=60) as response:
        resuming = response.status == 206
        if existing and not resuming:
            print("server ignored the range request; restarting the download", flush=True)
            existing = 0
        declared = response.headers.get("Content-Length")
        total = (int(declared) + existing) if declared else None
        mode = "ab" if resuming else "wb"
        got = existing
        started = time.perf_counter()
        last_line = started
        with dest.open(mode) as fh:
            while True:
                block = response.read(chunk)
                if not block:
                    break
                fh.write(block)
                got += len(block)
                now = time.perf_counter()
                if now - last_line >= 2.0:
                    rate = (got - existing) / max(now - started, 1e-9)
                    pct = f" ({100.0 * got / total:.1f}%)" if total else ""
                    print(f"  {_human(got)}{pct} at {_human(rate)}/s", flush=True)
                    last_line = now
    print(f"downloaded {_human(dest.stat().st_size)} -> {dest}", flush=True)
    return dest


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def extract(archive: Path, into: Path) -> Path:
    into.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive) as zf:
        members = zf.namelist()
        print(f"extracting {len(members):,} entries...", flush=True)
        zf.extractall(into)
    return into


def summarise(root: Path) -> None:
    csvs = sorted(root.rglob("*.csv"))
    total = sum(p.stat().st_size for p in csvs)
    print(f"\n{len(csvs):,} CSV series, {_human(total)} on disk under {root}")
    for p in csvs[:5]:
        print(f"  {p.relative_to(root)}  ({_human(p.stat().st_size)})")
    if len(csvs) > 5:
        print(f"  ... and {len(csvs) - 5:,} more")


def fetch_file_lists(track: str) -> None:
    """Fetch the benchmark's split lists, pinned to the commit they were read from."""
    import json

    with urllib.request.urlopen(
        f"https://api.github.com/repos/{FILE_LIST_REPO}/commits/main", timeout=30
    ) as response:
        commit = json.loads(response.read())["sha"]
    FILE_LIST_DIR.mkdir(parents=True, exist_ok=True)
    source_path = FILE_LIST_DIR / "SOURCE.json"
    source = json.loads(source_path.read_text(encoding="utf-8")) if source_path.exists() else {}
    for name in FILE_LISTS[track]:
        url = (
            f"https://raw.githubusercontent.com/{FILE_LIST_REPO}/{commit}/Datasets/File_List/{name}"
        )
        with urllib.request.urlopen(url, timeout=30) as response:
            body = response.read()
        (FILE_LIST_DIR / name).write_bytes(body)
        source[name] = {
            "repo": FILE_LIST_REPO,
            "commit": commit,
            "sha256": hashlib.sha256(body).hexdigest(),
            "series": max(0, len(body.decode("utf-8").strip().splitlines()) - 1),
        }
        print(f"split list {name}: {source[name]['series']} series @ {commit[:10]}")
    source_path.write_text(json.dumps(source, indent=2), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--track", choices=("M", "U"), default="M")
    ap.add_argument("--check", action="store_true", help="report on the local copy and exit")
    ap.add_argument(
        "--keep-archive", action="store_true", help="do not delete the zip after extract"
    )
    args = ap.parse_args(argv)
    archive = DATASETS_DIR / f"TSB-AD-{args.track}.zip"
    extract_dir = DATASETS_DIR / f"TSB-AD-{args.track}"

    if args.check:
        if not extract_dir.exists():
            print(f"not present: {extract_dir}", file=sys.stderr)
            return 1
        summarise(extract_dir)
        return 0

    if extract_dir.exists() and any(extract_dir.rglob("*.csv")):
        print(f"already extracted at {extract_dir}")
        summarise(extract_dir)
        fetch_file_lists(args.track)
        return 0

    free = shutil.disk_usage(DATASETS_DIR.parent).free
    if free < 3 * 1024**3:
        print(
            f"only {_human(free)} free; need roughly 2.5 GB for archive + extract",
            file=sys.stderr,
        )
        return 1

    download(TRACK_URL.format(track=args.track), archive)
    print(f"sha256 {sha256(archive)}", flush=True)
    extract(archive, DATASETS_DIR)
    if not args.keep_archive:
        archive.unlink(missing_ok=True)
    root = extract_dir if extract_dir.exists() else DATASETS_DIR
    summarise(root)
    fetch_file_lists(args.track)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
