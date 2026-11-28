"""The expected value of the stage 7a check: read from the wheel the deployed pipeline installs."""

import json
import zipfile
from pathlib import Path

import pytest

from procurement.build_info import BUILD_INFO_FILE, BuildInfo, render_module
from procurement.ops import deployed_package
from procurement.ops.deployed_package import DeployedPackageError, wheel_build_info, wheel_path

BUILD = BuildInfo("a" * 64, "b" * 40, True, "2026-11-28T10:00:00+00:00")
WHEEL = (
    "/Workspace/Users/someone/.bundle/p/dev/artifacts/.internal/procurement-0.1.0-py3-none-any.whl"
)


def make_wheel(path: Path, module: str | None) -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("procurement/__init__.py", "")
        if module is not None:
            archive.writestr(f"procurement/{BUILD_INFO_FILE}", module)
    return path


def settings(*dependencies: str) -> dict:
    return {"spec": {"environment": {"dependencies": list(dependencies)}}}


def test_the_wheel_is_the_one_in_the_pipeline_settings():
    assert wheel_path(settings("pyyaml>=6", WHEEL)) == WHEEL


@pytest.mark.parametrize(
    "pipeline",
    [settings(), settings("pyyaml"), settings(WHEEL, WHEEL + "2.whl"), {"spec": {}}],
    ids=["none", "no-wheel", "two-wheels", "no-environment"],
)
def test_anything_but_one_wheel_is_an_error(pipeline):
    with pytest.raises(DeployedPackageError, match="exactly one wheel"):
        wheel_path(pipeline)


def test_reads_the_build_information_of_a_wheel(tmp_path):
    assert wheel_build_info(make_wheel(tmp_path / "a.whl", render_module(BUILD))) == BUILD


def test_a_wheel_without_build_information_is_an_error(tmp_path):
    with pytest.raises(DeployedPackageError, match="no procurement/_build_info.py"):
        wheel_build_info(make_wheel(tmp_path / "a.whl", None))


def test_the_downloaded_file_is_parsed_and_not_run(tmp_path):
    marker = tmp_path / "ran"
    module = render_module(BUILD) + f"open({str(marker)!r}, 'w').close()\n"

    assert wheel_build_info(make_wheel(tmp_path / "a.whl", module)) == BUILD
    assert not marker.exists()


def test_a_missing_value_is_an_error(tmp_path):
    with pytest.raises(DeployedPackageError, match="CONTENT_HASH"):
        wheel_build_info(make_wheel(tmp_path / "a.whl", "GIT_SHA = 'x'\n"))


class FakeCli:
    """Stands in for the Databricks CLI."""

    def __init__(self):
        self.calls = []

    def __call__(self, *arguments: str) -> str:
        self.calls.append(arguments)
        match arguments[:2]:
            case ("bundle", "summary"):
                pipelines = {"procurement_pipeline": {"id": "pipeline-1"}}
                return json.dumps({"resources": {"pipelines": pipelines}})
            case ("pipelines", "get"):
                return json.dumps(settings(WHEEL))
            case ("workspace", "export"):
                make_wheel(Path(arguments[arguments.index("--file") + 1]), render_module(BUILD))
                return ""
        raise AssertionError(arguments)


def test_main_prints_the_hash_of_the_deployed_wheel(capsys):
    cli = FakeCli()

    deployed_package.main(["--target", "dev", "--profile", "free"], cli=cli)

    output = capsys.readouterr()
    assert output.out == BUILD.content_hash + "\n"  # alone, so a script can use it
    assert WHEEL in output.err
    assert cli.calls[1][:3] == ("pipelines", "get", "pipeline-1")
    assert cli.calls[2][:3] == ("workspace", "export", WHEEL)
    assert all(call[-2:] == ("--profile", "free") for call in cli.calls)


def test_main_without_a_deployed_pipeline_is_an_error():
    def cli(*arguments: str) -> str:
        return json.dumps({"resources": {"pipelines": {"procurement_pipeline": {}}}})

    with pytest.raises(DeployedPackageError, match="not deployed"):
        deployed_package.main([], cli=cli)
