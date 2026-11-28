"""Checks that the ingest job agrees with the pipeline and the generator."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]


def load_yaml(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def jobs() -> dict:
    return load_yaml("resources/jobs.yml")["resources"]["jobs"]


@pytest.fixture(scope="module")
def job(jobs) -> dict:
    return jobs["procurement_ingest"]


def resolve(text: str, target: str) -> str:
    """Substitute bundle variables as `bundle deploy -t <target>` would."""
    bundle = load_yaml("databricks.yml")
    overrides = bundle["targets"][target].get("variables", {})
    for name, definition in bundle["variables"].items():
        text = text.replace(f"${{var.{name}}}", overrides.get(name, definition.get("default")))
    return text


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_the_trigger_watches_the_landing_volume_of_the_pipeline(job, target):
    pipelines = load_yaml("resources/pipeline.yml")["resources"]["pipelines"]
    landing = pipelines["procurement_pipeline"]["configuration"]["procurement.landing_path"]
    url = job["trigger"]["file_arrival"]["url"]

    assert resolve(url, target) == resolve(landing, target) + "/"


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_manifests_are_written_outside_the_watched_path(jobs, job, target):
    (task,) = jobs["generate_data"]["tasks"]
    parameters = task["spark_python_task"]["parameters"]
    manifests = parameters[parameters.index("--manifest-output") + 1]

    watched = resolve(job["trigger"]["file_arrival"]["url"], target)

    assert not f"{resolve(manifests, target)}/".startswith(watched)


def test_the_trigger_is_not_paused_by_development_mode(job):
    # `mode: development` pauses triggers; a setting of the resource itself overrides that.
    assert job["trigger"]["pause_status"] == "UNPAUSED"


def test_the_trigger_waits_until_the_files_stop_arriving(job):
    # generate_data writes one file after another. 60 seconds is the smallest value allowed.
    assert job["trigger"]["file_arrival"]["wait_after_last_change_seconds"] >= 60


def test_a_second_run_waits_in_the_queue(job):
    assert job["max_concurrent_runs"] == 1
    assert job["queue"] == {"enabled": True}


def test_the_ingest_task_runs_a_normal_update_of_the_pipeline(job):
    task = next(t for t in job["tasks"] if t["task_key"] == "ingest_pipeline")

    # No full_refresh: a run processes only the new files.
    assert task["pipeline_task"] == {
        "pipeline_id": "${resources.pipelines.procurement_pipeline.id}"
    }
