"""The build information that the wheel carries, and the build hook that writes it."""

import os
import shutil
import subprocess
import sys
import types
import zipfile
from pathlib import Path

import pytest

from procurement import build_info
from procurement.build_info import BUILD_INFO_FILE, UNBUILT, BuildInfo, content_hash, render_module

ROOT = Path(__file__).parents[2]


def write(directory: Path, name: str, text: str) -> None:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode())


@pytest.fixture
def package(tmp_path) -> Path:
    directory = tmp_path / "package"
    write(directory, "__init__.py", "")
    write(directory, "rules.py", "LIMIT = 1\n")
    write(directory, "pipeline/gold.py", "NAME = 'gold'\n")
    return directory


def module_from(text: str) -> dict:
    namespace: dict = {}
    exec(text, namespace)
    return namespace


# --- content hash ------------------------------------------------------------------------------


def test_hash_is_a_sha256_that_does_not_depend_on_the_location(package, tmp_path):
    copy = shutil.copytree(package, tmp_path / "elsewhere" / "package")

    assert len(content_hash(package)) == 64
    assert content_hash(copy) == content_hash(package)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: write(p, "rules.py", "LIMIT = 2\n"),
        lambda p: write(p, "new.py", ""),
        lambda p: (p / "rules.py").rename(p / "renamed.py"),
        lambda p: (p / "pipeline" / "gold.py").rename(p / "gold.py"),
        lambda p: (p / "rules.py").unlink(),
        lambda p: write(p, "data.yml", "a: 1\n"),
    ],
    ids=["edit", "add", "rename", "move", "delete", "add-data-file"],
)
def test_hash_changes_with_the_package(package, change):
    before = content_hash(package)

    change(package)

    assert content_hash(package) != before


def test_hash_separates_file_names_from_contents(tmp_path):
    write(tmp_path / "one", "ab", "c")
    write(tmp_path / "two", "a", "bc")

    assert content_hash(tmp_path / "one") != content_hash(tmp_path / "two")


def test_hash_ignores_compiled_files_and_the_build_info_itself(package):
    before = content_hash(package)

    write(package, "__pycache__/rules.cpython-312.pyc", "x")
    write(package, "pipeline/__pycache__/gold.cpython-312.pyc", "x")
    write(package, "stray.pyc", "x")
    write(package, BUILD_INFO_FILE, "CONTENT_HASH = 'old'\n")

    assert content_hash(package) == before


def test_hash_of_an_empty_or_missing_directory_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="no package files"):
        content_hash(tmp_path / "missing")


# --- the generated module and how it is read ---------------------------------------------------


@pytest.mark.parametrize("dirty", [True, False, None])
def test_rendered_module_holds_the_values(dirty):
    info = BuildInfo("a" * 64, "b" * 40, dirty, "2026-11-28T10:00:00+00:00")

    namespace = module_from(render_module(info))

    assert namespace["CONTENT_HASH"] == info.content_hash
    assert namespace["GIT_SHA"] == info.git_sha
    assert namespace["GIT_DIRTY"] is dirty
    assert namespace["BUILT_AT"] == info.built_at


def test_read_returns_the_values_of_the_imported_module(monkeypatch):
    module = types.ModuleType("procurement._build_info")
    module.__dict__.update(module_from(render_module(BuildInfo("c" * 64, "d" * 40, True, "now"))))
    monkeypatch.setitem(sys.modules, "procurement._build_info", module)

    assert build_info.read() == BuildInfo("c" * 64, "d" * 40, True, "now")


def test_a_source_checkout_reads_as_unbuilt():
    # `uv sync` installs the package in editable mode, which gets no build information.
    assert build_info.read() == UNBUILT
    assert UNBUILT.content_hash == "unbuilt"


def test_a_broken_build_info_module_is_an_error_and_not_unbuilt(monkeypatch):
    monkeypatch.setitem(
        sys.modules, "procurement._build_info", types.ModuleType("procurement._build_info")
    )

    with pytest.raises(AttributeError):
        build_info.read()


# --- real wheel builds of a copy of the project ------------------------------------------------


def run(command: list[str], cwd: Path) -> None:
    # The ceiling stops git from finding a repository above the copy.
    env = os.environ | {"GIT_CEILING_DIRECTORIES": str(cwd.parent)}
    subprocess.run(command, cwd=cwd, env=env, check=True, capture_output=True)


def copy_of_project(destination: Path) -> Path:
    destination.mkdir()
    for name in ("pyproject.toml", "README.md", "hatch_build.py", ".gitignore"):
        shutil.copy(ROOT / name, destination / name)
    shutil.copytree(ROOT / "src", destination / "src", ignore=shutil.ignore_patterns("__pycache__"))
    return destination


def build_wheel(project: Path, output: Path) -> Path:
    run(["uv", "build", "--wheel", "--out-dir", str(output)], project)
    (wheel,) = output.glob("*.whl")
    return wheel


def build_info_of(wheel: Path) -> dict:
    with zipfile.ZipFile(wheel) as archive:
        return module_from(archive.read(f"procurement/{BUILD_INFO_FILE}").decode())


def git(project: Path, *arguments: str) -> None:
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.invalid"]
    run(["git", *identity, "-c", "commit.gpgsign=false", *arguments], project)


def test_wheel_carries_the_hash_of_exactly_the_files_it_ships(tmp_path):
    project = copy_of_project(tmp_path / "project")

    wheel = build_wheel(project, tmp_path / "dist")

    with zipfile.ZipFile(wheel) as archive:
        archive.extractall(tmp_path / "unpacked")
    assert build_info_of(wheel)["CONTENT_HASH"] == content_hash(tmp_path / "unpacked/procurement")
    assert build_info_of(wheel)["CONTENT_HASH"] == content_hash(project / "src/procurement")
    assert not (project / "src/procurement" / BUILD_INFO_FILE).exists()


def test_without_git_the_build_still_works(tmp_path):
    project = copy_of_project(tmp_path / "project")

    info = build_info_of(build_wheel(project, tmp_path / "dist"))

    assert info["GIT_SHA"] == "unknown"
    assert info["GIT_DIRTY"] is None


def test_uncommitted_changes_on_one_commit_give_different_hashes(tmp_path):
    project = copy_of_project(tmp_path / "project")
    git(project, "init")
    git(project, "add", ".")
    git(project, "commit", "-m", "base")
    changed = project / "src/procurement/rules.py"
    original = changed.read_bytes()

    clean = build_info_of(build_wheel(project, tmp_path / "clean"))
    changed.write_bytes(original + b"\n# first change\n")
    first = build_info_of(build_wheel(project, tmp_path / "first"))
    changed.write_bytes(original + b"\n# second change\n")
    second = build_info_of(build_wheel(project, tmp_path / "second"))
    changed.write_bytes(original)
    reverted = build_info_of(build_wheel(project, tmp_path / "reverted"))

    builds = (clean, first, second, reverted)
    assert len({build["GIT_SHA"] for build in builds}) == 1
    assert len(clean["GIT_SHA"]) == 40
    assert [build["GIT_DIRTY"] for build in builds] == [False, True, True, False]
    assert len({clean["CONTENT_HASH"], first["CONTENT_HASH"], second["CONTENT_HASH"]}) == 3
    # The hash names the code, not the build: the same code gives the same hash.
    assert reverted["CONTENT_HASH"] == clean["CONTENT_HASH"]
