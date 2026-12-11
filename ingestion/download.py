"""Download GH Archive hourly files for one or more days.

Usage:
    python ingestion/download.py --date 2026-11-02            # all 24 hours
    python ingestion/download.py --date 2026-11-02 --hours 0  # one hour, quick test
    python ingestion/download.py --date 2026-11-02 --days 3   # 3 days starting there

Files go to data/raw/dt=YYYY-MM-DD/YYYY-MM-DD-H.json.gz (H has no leading zero).
Idempotent: a file that already exists with the right size is skipped, and a
download is written to a .part file first, so a crash never leaves a half file.
"""
import argparse
import datetime as dt
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

BASE = "https://data.gharchive.org/{d}-{h}.json.gz"
RAW_DIR = os.path.join("data", "raw")


def download_hour(day: str, hour: int, retries: int = 3) -> tuple[str, int, float]:
    url = BASE.format(d=day, h=hour)
    out_dir = os.path.join(RAW_DIR, f"dt={day}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"{day}-{hour}.json.gz")

    for attempt in range(1, retries + 1):
        try:
            start = time.time()
            # HEAD first so a finished file is skipped without downloading again
            head = requests.head(url, timeout=30, allow_redirects=True)
            head.raise_for_status()
            size = int(head.headers.get("Content-Length", 0))
            if os.path.exists(out) and size and os.path.getsize(out) == size:
                return out, size, 0.0

            tmp = out + ".part"
            with requests.get(url, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            os.replace(tmp, out)  # atomic rename
            return out, os.path.getsize(out), time.time() - start
        except Exception as e:  # noqa: BLE001
            if attempt == retries:
                raise RuntimeError(f"{url} failed after {retries} tries: {e}") from e
            time.sleep(2 * attempt)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True, help="first day, YYYY-MM-DD")
    p.add_argument("--days", type=int, default=1)
    p.add_argument("--hours", type=int, nargs="*", default=list(range(24)))
    p.add_argument("--workers", type=int, default=6)
    a = p.parse_args()

    first = dt.date.fromisoformat(a.date)
    jobs = [((first + dt.timedelta(days=i)).isoformat(), h) for i in range(a.days) for h in a.hours]

    total_bytes, t0 = 0, time.time()
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        futs = {ex.submit(download_hour, d, h): (d, h) for d, h in jobs}
        for f in as_completed(futs):
            path, size, secs = f.result()
            total_bytes += size
            note = "skipped (already there)" if secs == 0 else f"{secs:.1f}s"
            print(f"{path}  {size / 1e6:.1f} MB  {note}")

    print(f"\n{len(jobs)} files, {total_bytes / 1e9:.2f} GB compressed, {time.time() - t0:.0f}s total")


if __name__ == "__main__":
    main()
