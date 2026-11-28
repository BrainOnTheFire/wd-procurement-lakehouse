"""Hatch build hook: puts `procurement/_build_info.py` into the wheel.

Enabled in pyproject.toml. The logic is in src/procurement/build_info.py, where it is tested.
"""

import importlib.util
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


def load_build_info(root: Path):
    """Load build_info.py by its path: the package itself is not installed during the build."""
    name = "procurement_build_info"
    spec = importlib.util.spec_from_file_location(name, root / "src/procurement/build_info.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclass looks its module up here
    spec.loader.exec_module(module)
    return module


def git_output(root: Path, *arguments: str) -> str | None:
    try:
        result = subprocess.run(
            ["git", *arguments], cwd=root, capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError):
        return None  # no git, or not a repository: the build must still work
    return result.stdout.strip()


class BuildInfoHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict) -> None:
        if version == "editable":
            return  # the sources change after the build, so any recorded hash would go stale
        root = Path(self.root)
        build_info = load_build_info(root)
        sha = git_output(root, "rev-parse", "HEAD")
        status = git_output(root, "status", "--porcelain")
        info = build_info.BuildInfo(
            content_hash=build_info.content_hash(root / "src/procurement"),
            git_sha=sha or build_info.UNKNOWN,
            git_dirty=None if sha is None or status is None else bool(status),
            built_at=datetime.now(UTC).isoformat(timespec="seconds"),
        )
        # Written outside the source tree; force_include adds it to the wheel.
        self._directory = tempfile.TemporaryDirectory()
        generated = Path(self._directory.name) / build_info.BUILD_INFO_FILE
        generated.write_text(build_info.render_module(info), encoding="utf-8")
        build_data["force_include"][str(generated)] = f"procurement/{build_info.BUILD_INFO_FILE}"

    def finalize(self, version: str, build_data: dict, artifact_path: str) -> None:
        if directory := getattr(self, "_directory", None):
            directory.cleanup()
