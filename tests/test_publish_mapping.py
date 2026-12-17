"""Tests for the script that copies the model mapping to the volume."""

import publish_mapping


def test_publish_copies_the_file_into_a_new_folder(tmp_path):
    source = tmp_path / "model_mapping.csv"
    source.write_text("handelsbenaming_raw,model,model_variant\nBYD SEAL,SEAL,\n")

    target = publish_mapping.publish(source, tmp_path / "volume" / "reference")

    assert target == tmp_path / "volume" / "reference" / "model_mapping.csv"
    assert target.read_text() == source.read_text()


def test_publish_replaces_an_earlier_copy(tmp_path):
    source = tmp_path / "model_mapping.csv"
    target_dir = tmp_path / "reference"

    source.write_text("old\n")
    publish_mapping.publish(source, target_dir)
    source.write_text("new\n")
    publish_mapping.publish(source, target_dir)

    assert (target_dir / "model_mapping.csv").read_text() == "new\n"
