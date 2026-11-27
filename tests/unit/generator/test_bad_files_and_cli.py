import json

import pytest

from procurement.generator.cli import main, parse_args
from procurement.generator.config import SOURCES
from procurement.generator.run import generate

from .file_checks import read_records


@pytest.mark.parametrize(
    ("kind", "reason", "outcome", "rows"),
    [
        ("empty", "EMPTY_FILE", "FILE_REJECTED", 0),
        ("missing_column", "MISSING_COLUMN", "QUARANTINED", 5),
    ],
)
def test_bad_file_is_added_next_to_the_valid_one(tmp_path, kind, reason, outcome, rows):
    manifest = generate(tmp_path, "small", 42, 1, bad_file=kind)

    supplier_files = [f["file"] for f in manifest["files"] if f["source"] == "supplier"]
    assert len(supplier_files) == 2
    (entry,) = manifest["bad_files"]
    assert entry["reason_code"] == reason
    assert entry["expected_outcome"] == outcome
    assert entry["row_count"] == rows
    assert entry["file"] == supplier_files[1]
    assert len(read_records(tmp_path / entry["file"], "supplier")) == rows

    header = (tmp_path / entry["file"]).read_text(encoding="utf-8").splitlines()[0].split(",")
    expected = list(SOURCES["supplier"].columns)
    if kind == "missing_column":
        expected.remove("supplier_id")
    assert header == expected


def test_bad_file_does_not_change_the_other_files(tmp_path):
    plain = generate(tmp_path / "plain", "small", 42, 1)
    generate(tmp_path / "bad", "small", 42, 1, bad_file="missing_column")

    for file in plain["files"]:
        name = file["file"]
        assert (tmp_path / "plain" / name).read_bytes() == (tmp_path / "bad" / name).read_bytes()


def test_cli_writes_files_and_manifest(tmp_path, capsys):
    main(["--output", str(tmp_path), "--run", "delta", "--day", "1", "--bad-file", "empty"])

    path = tmp_path / "_manifest" / "delta_0001" / "expected_rejections.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    assert all((tmp_path / f["file"]).is_file() for f in manifest["files"])
    assert "1 bad files" in capsys.readouterr().out


def test_cli_manifest_output_moves_the_manifest_out_of_the_data_folder(tmp_path):
    landing, manifests = tmp_path / "landing", tmp_path / "manifests"

    main(["--output", str(landing), "--manifest-output", str(manifests)])

    assert (manifests / "day0" / "expected_rejections.json").is_file()
    assert not (landing / "_manifest").exists()
    assert not list(landing.rglob("expected_rejections.json"))


def test_cli_defaults():
    args = parse_args(["--output", "x"])

    assert (args.scale, args.seed, args.run, args.day, args.bad_file) == (
        "small",
        42,
        "day0",
        0,
        "none",
    )


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--output", "x", "--run", "delta"],
        ["--output", "x", "--run", "delta", "--day", "0"],
        ["--output", "x", "--run", "delta", "--day", "366"],
        ["--output", "x", "--day", "2"],
        ["--output", "x", "--scale", "huge"],
    ],
)
def test_cli_rejects_invalid_arguments(argv):
    with pytest.raises(SystemExit):
        parse_args(argv)
