"""Remove old snapshots from a landing folder and keep the most recent ones.

Only the brand comparison uses this. It needs the latest snapshot, plus a few
earlier ones to compare with. The BYD landing volume is never cleaned: its
snapshots are the history of the parc and cannot be downloaded again.

Usage:
    python remove_old_snapshots.py --landing-dir <folder> --keep 14
"""

import argparse
import logging
import re
import shutil
from pathlib import Path

# The folders the extract writes: <landing-dir>/<dataset>/snapshot_date=YYYY-MM-DD
DATASETS = ("vehicles", "fuel", "manifests")
SNAPSHOT_FOLDER = re.compile(r"snapshot_date=(\d{4}-\d{2}-\d{2})")

log = logging.getLogger("remove_old_snapshots")


def remove_old_snapshots(landing_dir, keep):
    """Delete the folders of all but the `keep` most recent snapshot dates.

    Counting dates instead of days means the newest snapshots always stay,
    also when the job has not run for a while. Returns the removed dates.
    """
    if keep < 1:
        raise ValueError("keep must be at least 1, or no snapshot would be left")

    folders_by_date = {}
    for dataset in DATASETS:
        for folder in (landing_dir / dataset).glob("snapshot_date=*"):
            match = SNAPSHOT_FOLDER.fullmatch(folder.name)
            if match and folder.is_dir():
                folders_by_date.setdefault(match.group(1), []).append(folder)

    # Dates written as YYYY-MM-DD sort correctly as text.
    old_dates = sorted(folders_by_date)[:-keep]
    for snapshot_date in old_dates:
        for folder in folders_by_date[snapshot_date]:
            shutil.rmtree(folder)
    return old_dates


def main():
    parser = argparse.ArgumentParser(description="Remove old snapshots from a landing folder.")
    parser.add_argument("--landing-dir", required=True, type=Path, help="folder the extract writes to")
    parser.add_argument("--keep", required=True, type=int, help="number of most recent snapshot dates to keep")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    removed = remove_old_snapshots(args.landing_dir, args.keep)
    log.info("removed %d snapshot dates from %s: %s", len(removed), args.landing_dir, ", ".join(removed) or "none")


if __name__ == "__main__":
    main()
