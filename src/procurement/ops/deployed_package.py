"""Print the content hash of the package that the deployed pipeline installs.

    uv run python -m procurement.ops.deployed_package --target dev

Runs on a developer machine or in CI, with the Databricks CLI. It takes the wheel path from the
deployed pipeline settings, downloads that wheel and reads its build information, so it does not
depend on the working tree or on dist/, which may have changed since the deploy. The hash goes to
stdout, the details to stderr. It is the parameter of
tests/integration/stage7a_package_checks.sql.
"""

import argparse
import ast
import json
import subprocess
import sys
import tempfile
import zipfile
from collections.abc import Callable, Sequence
from pathlib import Path

from procurement.build_info import BUILD_INFO_FILE, BuildInfo

PIPELINE = "procurement_pipeline"  # its key in resources/pipeline.yml
MEMBER = f"procurement/{BUILD_INFO_FILE}"


class DeployedPackageError(RuntimeError):
    pass


def run_cli(*arguments: str) -> str:
    command = ["databricks", *arguments]
    result = subprocess.run(command, capture_output=True, encoding="utf-8")
    if result.returncode:
        raise DeployedPackageError(f"{' '.join(command)} failed:\n{result.stderr}")
    return result.stdout


def wheel_path(pipeline: dict) -> str:
    """The wheel in the settings of a pipeline, as `databricks pipelines get` returns them."""
    environment = pipeline.get("spec", {}).get("environment", {})
    wheels = [entry for entry in environment.get("dependencies", []) if entry.endswith(".whl")]
    if len(wheels) != 1:
        raise DeployedPackageError(f"expected exactly one wheel in the pipeline, found {wheels}")
    return wheels[0]


def wheel_build_info(wheel: Path) -> BuildInfo:
    """Parses the build information. A downloaded file is not imported or executed."""
    with zipfile.ZipFile(wheel) as archive:
        if MEMBER not in archive.namelist():
            raise DeployedPackageError(f"no {MEMBER} in the wheel: built without the build hook")
        tree = ast.parse(archive.read(MEMBER).decode("utf-8"))
    values = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    try:
        return BuildInfo(
            content_hash=values["CONTENT_HASH"],
            git_sha=values["GIT_SHA"],
            git_dirty=values["GIT_DIRTY"],
            built_at=values["BUILT_AT"],
        )
    except KeyError as missing:
        raise DeployedPackageError(f"{MEMBER} has no {missing.args[0]}") from None


def main(argv: Sequence[str] | None = None, cli: Callable[..., str] = run_cli) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("-t", "--target", default="dev", help="bundle target (default: dev)")
    parser.add_argument("-p", "--profile", help="Databricks CLI profile")
    args = parser.parse_args(argv)
    profile = ["--profile", args.profile] if args.profile else []

    def databricks(*arguments: str) -> str:
        return cli(*arguments, *profile)

    summary = json.loads(
        databricks("bundle", "summary", "--target", args.target, "--output", "json")
    )
    pipeline_id = summary["resources"]["pipelines"][PIPELINE].get("id")
    if not pipeline_id:
        raise DeployedPackageError(f"{PIPELINE} is not deployed to target {args.target!r}")
    settings = json.loads(databricks("pipelines", "get", pipeline_id, "--output", "json"))
    remote = wheel_path(settings)
    with tempfile.TemporaryDirectory() as directory:
        local = Path(directory) / "deployed.whl"
        databricks("workspace", "export", remote, "--format", "AUTO", "--file", str(local))
        info = wheel_build_info(local)
    print(f"wheel:    {remote}", file=sys.stderr)
    print(f"git:      {info.git_sha} (uncommitted changes: {info.git_dirty})", file=sys.stderr)
    print(f"built at: {info.built_at}", file=sys.stderr)
    print(info.content_hash)


if __name__ == "__main__":
    try:
        main()
    except DeployedPackageError as error:
        sys.exit(str(error))
