"""
Download the raw NYC TLC files used by the pipeline and write a manifest
(source URL, retrieval time, size, SHA-256) so the exact inputs can be cited
and re-checked. Raw files are never modified after download.

Usage (Colab):  !python src/download_data.py            # all months in SIZES
                !python src/download_data.py --size S1  # only S1 months
"""
import argparse
import hashlib
import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as C  # noqa: E402


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch(url: str, dest: Path) -> dict:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        print(f"  exists, skipped: {dest.name}")
        status = "existing"
    else:
        print(f"  downloading {url}")
        tmp = dest.with_suffix(dest.suffix + ".part")
        urllib.request.urlretrieve(url, tmp)
        tmp.rename(dest)
        status = "downloaded"
    return {
        "file": dest.name,
        "url": url,
        "status": status,
        "retrieved_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "bytes": dest.stat().st_size,
        "sha256": sha256(dest),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", choices=list(C.SIZES), help="download only this size's months")
    args = ap.parse_args()

    months = C.SIZES[args.size] if args.size else sorted({m for ms in C.SIZES.values() for m in ms})
    entries = [fetch(C.ZONE_URL, C.RAW_DIR / C.ZONE_FILE)]
    for m in months:
        entries.append(fetch(C.TRIP_URL.format(month=m), C.RAW_DIR / f"yellow_tripdata_{m}.parquet"))

    manifest_path = C.RAW_DIR / "download_manifest.json"
    old = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    for e in entries:
        # keep the first retrieval date for files that were already present
        if e["status"] == "existing" and e["file"] in old:
            e["retrieved_utc"] = old[e["file"]].get("retrieved_utc", e["retrieved_utc"])
        old[e["file"]] = e
    manifest_path.write_text(json.dumps(old, indent=2))
    print(f"Manifest written: {manifest_path}")


if __name__ == "__main__":
    main()
