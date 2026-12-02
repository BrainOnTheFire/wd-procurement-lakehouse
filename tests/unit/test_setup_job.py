"""Checks that the setup job definition, its command line and the generate_data job agree."""

import runpy
import sys
from pathlib import Path

import pytest
import yaml

from procurement.ops.setup import parse_args, setup_statements

ROOT = Path(__file__).parents[2]


def load_yaml(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def bundle() -> dict:
    return load_yaml("databricks.yml")


@pytest.fixture(scope="module")
def jobs() -> dict:
    return load_yaml("resources/jobs.yml")["resources"]["jobs"]


def resolve(text: str, bundle: dict, target: str) -> str:
    """Substitute bundle variables as `bundle deploy -t <target>` would."""
    overrides = bundle["targets"][target].get("variables", {})
    for name, definition in bundle["variables"].items():
        text = text.replace(f"${{var.{name}}}", overrides.get(name, definition.get("default")))
    return text


def task_arguments(job: dict, bundle: dict, target: str) -> list[str]:
    (task,) = job["tasks"]
    return [resolve(a, bundle, target) for a in task["spark_python_task"]["parameters"]]


def test_default_catalog_is_the_dedicated_one(bundle):
    assert bundle["variables"]["catalog"]["default"] == "procurement"


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_job_parameters_are_accepted_by_the_command_line(jobs, bundle, target, prefix):
    args = parse_args(task_arguments(jobs["setup"], bundle, target))

    assert (args.catalog, args.schema_prefix) == ("procurement", prefix)


def test_every_argument_is_a_single_token(jobs):
    """An empty prod prefix must not become a separate, empty argument."""
    (task,) = jobs["setup"]["tasks"]

    assert all(a.startswith("--") and "=" in a for a in task["spark_python_task"]["parameters"])


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_setup_creates_the_volumes_generate_data_writes_to(jobs, bundle, target):
    args = parse_args(task_arguments(jobs["setup"], bundle, target))
    created = {
        "/Volumes/" + s.split()[-1].replace("`", "").replace(".", "/")
        for s in setup_statements(args.catalog, args.schema_prefix)
        if s.startswith("CREATE VOLUME")
    }
    generator = task_arguments(jobs["generate_data"], bundle, target)
    written = {generator[generator.index(o) + 1] for o in ("--output", "--manifest-output")}

    assert written == created


def test_job_is_serverless_and_never_runs_twice_at_once(jobs):
    job = jobs["setup"]
    (task,) = job["tasks"]

    assert job["max_concurrent_runs"] == 1
    assert task["environment_key"] in {e["environment_key"] for e in job["environments"]}
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()
    assert "job_clusters" not in job


def test_entry_point_runs_the_setup_on_the_spark_session(jobs, bundle, monkeypatch):
    statements = []

    class FakeResult:
        def collect(self):
            return []

    class FakeSpark:
        def sql(self, statement):
            statements.append(statement)
            return FakeResult()

    class FakeBuilder:
        def getOrCreate(self):
            return FakeSpark()

    class FakeSparkSession:
        builder = FakeBuilder()

    monkeypatch.setattr("pyspark.sql.SparkSession", FakeSparkSession)
    (task,) = jobs["setup"]["tasks"]
    script = (ROOT / "resources" / task["spark_python_task"]["python_file"]).resolve()
    arguments = task_arguments(jobs["setup"], bundle, "dev")
    monkeypatch.setattr(sys, "argv", [str(script), *arguments])

    runpy.run_path(str(script), run_name="__main__")

    # The catalog (the fake has none), then the DDL, then the schema tags: read, and set.
    expected = setup_statements("procurement", "dev_")
    assert statements[:2] == ["SHOW CATALOGS", "CREATE CATALOG IF NOT EXISTS `procurement`"]
    assert statements[2 : 2 + len(expected)] == expected
    assert [s.split()[0] for s in statements[2 + len(expected) :]] == ["SELECT"] + ["ALTER"] * 4
