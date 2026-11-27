import hashlib
import os
import subprocess
import sys
from pathlib import Path

from procurement.generator.run import generate


def snapshot(folder: Path) -> dict[str, str]:
    return {
        path.relative_to(folder).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def run_cli(output: Path, hash_seed: str) -> None:
    command = [sys.executable, "-m", "procurement.generator.cli", "--output", str(output)]
    command += ["--run", "delta", "--day", "2"]
    subprocess.run(
        command, check=True, capture_output=True, env={**os.environ, "PYTHONHASHSEED": hash_seed}
    )


def test_same_arguments_give_identical_files_across_processes(tmp_path):
    # Separate interpreters with different hash seeds catch any reliance on set ordering.
    run_cli(tmp_path / "a", "1")
    run_cli(tmp_path / "b", "2")

    first = snapshot(tmp_path / "a")
    assert len(first) > 5
    assert first == snapshot(tmp_path / "b")


def test_another_seed_gives_different_data(tmp_path):
    generate(tmp_path / "a", "small", 42, 0)
    generate(tmp_path / "b", "small", 43, 0)

    first, second = snapshot(tmp_path / "a"), snapshot(tmp_path / "b")
    supplier_file = "supplier/supplier_20251231_230000.csv"
    assert first[supplier_file] != second[supplier_file]


def test_delta_does_not_depend_on_earlier_runs_being_written(tmp_path, landing):
    generate(tmp_path, "small", 42, 3)

    alone = snapshot(tmp_path)
    together = snapshot(landing)  # written after day0, delta 1 and delta 2
    assert alone == {name: together[name] for name in alone}


def test_text_files_use_lf_line_endings(landing):
    text_files = [p for p in landing.rglob("*") if p.is_file() and p.suffix != ".parquet"]

    assert text_files
    assert not [p.name for p in text_files if b"\r" in p.read_bytes()]
