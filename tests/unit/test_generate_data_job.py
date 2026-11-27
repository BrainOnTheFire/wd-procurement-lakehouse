"""Checks that the job definition and the generator command line agree."""

import re
import runpy
import sys
from pathlib import Path

import pytest
import yaml

from procurement.generator.cli import parse_args

ROOT = Path(__file__).parents[2]


@pytest.fixture(scope="module")
def job() -> dict:
    resources = yaml.safe_load((ROOT / "resources" / "jobs.yml").read_text(encoding="utf-8"))
    return resources["resources"]["jobs"]["generate_data"]


def task_arguments(job: dict, overrides: dict[str, str] | None = None) -> list[str]:
    """The task parameters with job parameters substituted, as Databricks would pass them."""
    values = {p["name"]: p["default"] for p in job["parameters"]} | (overrides or {})
    (task,) = job["tasks"]
    return [
        re.sub(r"\{\{job\.parameters\.(\w+)\}\}", lambda m: values[m.group(1)], argument)
        for argument in task["spark_python_task"]["parameters"]
    ]


@pytest.mark.parametrize(
    "overrides", [None, {"run": "delta", "day": "3", "bad_file": "empty", "scale": "full"}]
)
def test_job_parameters_are_accepted_by_the_command_line(job, overrides):
    args = parse_args(task_arguments(job, overrides))

    assert args.run == (overrides or {}).get("run", "day0")


def test_manifests_are_written_outside_the_landing_volume(job):
    args = parse_args(task_arguments(job))

    assert args.output.endswith("ops/landing")
    assert args.manifest_output.endswith("ops/manifests")
    assert not args.manifest_output.startswith(args.output + "/")


def test_entry_point_runs_the_generator(job, tmp_path, monkeypatch):
    (task,) = job["tasks"]
    script = (ROOT / "resources" / task["spark_python_task"]["python_file"]).resolve()
    monkeypatch.setattr(sys, "argv", [str(script), "--output", str(tmp_path)])

    runpy.run_path(str(script), run_name="__main__")

    assert (tmp_path / "_manifest" / "day0" / "expected_rejections.json").is_file()
