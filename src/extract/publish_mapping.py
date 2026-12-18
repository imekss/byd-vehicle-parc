"""Copy a reference file to a landing volume.

The model mapping and the brand groups are maintained in Git, in the folder
reference. A pipeline can only read files from a Unity Catalog volume, so the
daily jobs copy the deployed file there before their pipeline runs.

Usage:
    python publish_mapping.py --source reference/model_mapping.csv --target-dir <folder>
"""

import argparse
import logging
import shutil
from pathlib import Path

log = logging.getLogger("publish_mapping")


def publish(source, target_dir):
    """Copy the file into the folder, replacing an earlier copy."""
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / source.name
    shutil.copyfile(source, target)
    return target


def main():
    parser = argparse.ArgumentParser(description="Copy a reference file to a landing volume.")
    parser.add_argument("--source", required=True, type=Path, help="path of the file, for example reference/model_mapping.csv")
    parser.add_argument("--target-dir", required=True, type=Path, help="folder in the volume")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    target = publish(args.source, args.target_dir)
    log.info("copied %s to %s", args.source, target)


if __name__ == "__main__":
    main()
