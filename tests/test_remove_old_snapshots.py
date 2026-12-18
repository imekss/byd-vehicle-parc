"""Tests for the script that removes old snapshots from a landing folder."""

import pytest

import remove_old_snapshots


def make_snapshots(landing_dir, dates):
    """Create the folders and files the extract writes for the given dates."""
    for snapshot_date in dates:
        for dataset in remove_old_snapshots.DATASETS:
            folder = landing_dir / dataset / f"snapshot_date={snapshot_date}"
            folder.mkdir(parents=True)
            (folder / "data.json").write_text("{}\n")


def snapshot_dates(landing_dir, dataset):
    return sorted(folder.name for folder in (landing_dir / dataset).iterdir())


def test_the_most_recent_dates_are_kept_and_the_older_ones_removed(tmp_path):
    make_snapshots(tmp_path, ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"])

    removed = remove_old_snapshots.remove_old_snapshots(tmp_path, keep=2)

    assert removed == ["2026-12-15", "2026-12-16"]
    for dataset in remove_old_snapshots.DATASETS:
        assert snapshot_dates(tmp_path, dataset) == ["snapshot_date=2026-12-17", "snapshot_date=2026-12-18"]


def test_nothing_is_removed_when_there_are_no_more_dates_than_kept(tmp_path):
    make_snapshots(tmp_path, ["2026-12-17", "2026-12-18"])

    assert remove_old_snapshots.remove_old_snapshots(tmp_path, keep=14) == []
    assert snapshot_dates(tmp_path, "vehicles") == ["snapshot_date=2026-12-17", "snapshot_date=2026-12-18"]


def test_other_folders_and_files_are_left_alone(tmp_path):
    make_snapshots(tmp_path, ["2026-12-17", "2026-12-18"])
    reference = tmp_path / "reference"
    reference.mkdir()
    (reference / "brand_groups.csv").write_text("merk,brand\n")
    (tmp_path / "vehicles" / "snapshot_date=not-a-date").mkdir()

    remove_old_snapshots.remove_old_snapshots(tmp_path, keep=1)

    assert (reference / "brand_groups.csv").exists()
    assert snapshot_dates(tmp_path, "vehicles") == ["snapshot_date=2026-12-18", "snapshot_date=not-a-date"]


def test_keeping_no_snapshot_at_all_is_refused(tmp_path):
    make_snapshots(tmp_path, ["2026-12-18"])

    with pytest.raises(ValueError, match="at least 1"):
        remove_old_snapshots.remove_old_snapshots(tmp_path, keep=0)

    assert snapshot_dates(tmp_path, "vehicles") == ["snapshot_date=2026-12-18"]
