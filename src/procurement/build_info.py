"""Which code is this? The build information that a wheel carries.

The build hook (hatch_build.py) writes `procurement/_build_info.py` into the wheel, never into the
source tree. `read()` returns its values from the imported module, so they describe the code that
is running, also when newer files are installed or deployed.

The hook loads this file by its path while the package is not installed yet, so it must import
only the standard library.
"""

import hashlib
import importlib
from dataclasses import dataclass
from pathlib import Path

BUILD_INFO_MODULE = "procurement._build_info"
BUILD_INFO_FILE = "_build_info.py"
UNKNOWN = "unknown"


@dataclass(frozen=True)
class BuildInfo:
    content_hash: str  # of the package files: the same code gives the same hash
    git_sha: str
    git_dirty: bool | None  # uncommitted changes anywhere in the repository; None without git
    built_at: str


# A source checkout, as `uv sync` installs it, has no build information.
UNBUILT = BuildInfo(content_hash="unbuilt", git_sha=UNKNOWN, git_dirty=None, built_at=UNKNOWN)


def _is_package_file(relative: Path) -> bool:
    if "__pycache__" in relative.parts or relative.suffix in (".pyc", ".pyo"):
        return False
    return relative.as_posix() != BUILD_INFO_FILE


def content_hash(package_directory: Path) -> str:
    """SHA-256 over the relative path and the bytes of every package file."""
    files = {
        relative.as_posix(): path
        for path in package_directory.rglob("*")
        if path.is_file() and _is_package_file(relative := path.relative_to(package_directory))
    }
    if not files:
        raise ValueError(f"no package files in {package_directory}")
    digest = hashlib.sha256()
    # Sorted by the text of the path, which is the same order on Windows and Linux.
    for name in sorted(files):
        data = files[name].read_bytes()
        # The NUL and the length mark where a name and a content end.
        digest.update(f"{name}\0{len(data)}\0".encode())
        digest.update(data)
    return digest.hexdigest()


def render_module(info: BuildInfo) -> str:
    """Source code of `_build_info.py`."""
    return (
        '"""Written by the build hook (hatch_build.py)."""\n\n'
        f"CONTENT_HASH = {info.content_hash!r}\n"
        f"GIT_SHA = {info.git_sha!r}\n"
        f"GIT_DIRTY = {info.git_dirty!r}\n"
        f"BUILT_AT = {info.built_at!r}\n"
    )


def read() -> BuildInfo:
    """The values of the imported build information, or UNBUILT if the package has none."""
    try:
        module = importlib.import_module(BUILD_INFO_MODULE)
    except ModuleNotFoundError as error:
        if error.name != BUILD_INFO_MODULE:
            raise
        return UNBUILT
    return BuildInfo(
        content_hash=module.CONTENT_HASH,
        git_sha=module.GIT_SHA,
        git_dirty=module.GIT_DIRTY,
        built_at=module.BUILT_AT,
    )
