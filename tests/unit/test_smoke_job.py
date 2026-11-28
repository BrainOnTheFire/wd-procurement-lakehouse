"""Checks that the smoke job definition and its command line agree."""

from pathlib import Path

import pytest
import yaml

from procurement.ops import smoke_checks

ROOT = Path(__file__).parents[2]


def load_yaml(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def job() -> dict:
    return load_yaml("resources/jobs.yml")["resources"]["jobs"]["smoke"]


def arguments(job: dict, target: str, parameters: dict | None = None) -> list[str]:
    """The task arguments as `bundle run smoke -t <target>` would pass them."""
    bundle = load_yaml("databricks.yml")
    overrides = bundle["targets"][target].get("variables", {})
    values = {p["name"]: p["default"] for p in job["parameters"]} | (parameters or {})
    (task,) = job["tasks"]
    found = []
    for argument in task["spark_python_task"]["parameters"]:
        argument = argument.replace("${workspace.file_path}", "/Workspace/files")
        for name, definition in bundle["variables"].items():
            value = overrides.get(name, definition.get("default"))
            argument = argument.replace(f"${{var.{name}}}", value)
        for name, value in values.items():
            argument = argument.replace(f"{{{{job.parameters.{name}}}}}", value)
        found.append(argument)
    # Nothing is left that no one would fill in, and each argument is one token.
    assert not [a for a in found if "{" in a]
    assert all(a.startswith("--") and "=" in a for a in found)
    return found


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_the_task_gets_what_its_command_line_needs(job, target, prefix):
    parsed = smoke_checks.parse_args(arguments(job, target, {"expected_content_hash": "a" * 64}))

    assert (parsed.catalog, parsed.schema_prefix) == ("procurement", prefix)
    assert parsed.expected_content_hash == "a" * 64
    assert (ROOT / parsed.sources_path.removeprefix("/Workspace/files/")).is_file()


def test_a_run_without_the_hash_cannot_pass_the_package_check(job):
    parsed = smoke_checks.parse_args(arguments(job, "prod"))

    assert not smoke_checks.CONTENT_HASH.fullmatch(parsed.expected_content_hash)


def test_the_job_is_serverless_runs_only_when_asked_and_is_not_retried(job):
    (task,) = job["tasks"]

    assert not {"trigger", "schedule", "continuous"} & job.keys()
    assert job["max_concurrent_runs"] == 1
    assert task["max_retries"] == 0
    assert task["disable_auto_optimization"] is True
    assert task["environment_key"] in {e["environment_key"] for e in job["environments"]}
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()
    assert "job_clusters" not in job


def test_the_task_runs_its_entry_point(job):
    (task,) = job["tasks"]
    script = (ROOT / "resources" / task["spark_python_task"]["python_file"]).resolve()

    assert f"from {smoke_checks.__name__} import main" in script.read_text(encoding="utf-8")
