"""Checks that the ingest job agrees with the pipeline, the generator and its Python tasks."""

import re
from pathlib import Path

import pytest
import yaml

from procurement.ops import apply_tags, notify, reconcile

ROOT = Path(__file__).parents[2]
PIPELINE_ID = "e634fd4e-5d91-471b-bc7c-d4b256ef5f77"
# What a run would put in place of the references that only the job knows.
RUN_VALUES = {
    "${workspace.file_path}": "/Workspace/files",
    "${resources.pipelines.procurement_pipeline.id}": PIPELINE_ID,
    "{{job.run_id}}": "454492775927400",
    "{{job.start_time.timestamp_ms}}": "1795865015297",
    "{{tasks.ingest_pipeline.result_state}}": "success",
    "{{tasks.reconcile.result_state}}": "failed",
}
PYTHON_TASKS = {"reconcile": reconcile, "apply_tags": apply_tags, "notify_on_failure": notify}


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


def test_the_pause_status_of_the_trigger_is_a_bundle_variable(job):
    # A setting of the resource itself overrides what `mode: development` does to triggers, so
    # the variable decides on every target, also with `--var` on dev.
    assert job["trigger"]["pause_status"] == "${var.ingest_trigger_pause_status}"


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_the_trigger_is_paused_by_default_on_every_target(job, target):
    assert resolve(job["trigger"]["pause_status"], target) == "PAUSED"


def test_only_the_variable_default_sets_the_pause_status():
    # A target that set it would unpause every deploy of that target. A new target inherits the
    # paused default.
    bundle = load_yaml("databricks.yml")

    assert bundle["variables"]["ingest_trigger_pause_status"]["default"] == "PAUSED"
    for target in bundle["targets"].values():
        assert "ingest_trigger_pause_status" not in target.get("variables", {})


def test_the_trigger_waits_until_the_files_stop_arriving(job):
    # generate_data writes one file after another. 60 seconds is the smallest value allowed.
    assert job["trigger"]["file_arrival"]["wait_after_last_change_seconds"] >= 60


def test_a_second_run_waits_in_the_queue(job):
    assert job["max_concurrent_runs"] == 1
    assert job["queue"] == {"enabled": True}


def tasks_of(job: dict) -> dict:
    return {task["task_key"]: task for task in job["tasks"]}


def test_the_ingest_task_runs_a_normal_update_of_the_pipeline(job):
    task = tasks_of(job)["ingest_pipeline"]

    # No full_refresh: a run processes only the new files.
    assert task["pipeline_task"] == {
        "pipeline_id": "${resources.pipelines.procurement_pipeline.id}"
    }


def test_the_task_graph_and_its_conditions(job):
    graph = {
        key: (sorted(d["task_key"] for d in task.get("depends_on", [])), task.get("run_if"))
        for key, task in tasks_of(job).items()
    }

    assert graph == {
        "ingest_pipeline": ([], None),
        # Also after a failed update: it reports what was loaded.
        "reconcile": (["ingest_pipeline"], "ALL_DONE"),
        # Only after a successful update (the default condition).
        "apply_tags": (["ingest_pipeline"], None),
        # On both: a failed update must reach it even if reconcile succeeded.
        "notify_on_failure": (["ingest_pipeline", "reconcile"], "AT_LEAST_ONE_FAILED"),
    }


def test_apply_tags_is_a_leaf_so_that_its_failure_fails_the_run(job):
    """A run counts as failed by its last tasks: nothing may wait for apply_tags."""
    depended_on = {d["task_key"] for task in job["tasks"] for d in task.get("depends_on", [])}

    assert "apply_tags" not in depended_on


def test_at_most_five_tasks_run_at_once(job):
    # Free Edition: at most 5 concurrent tasks. The widest level is 2: reconcile and apply_tags.
    assert len(job["tasks"]) <= 5


def test_the_failure_email_goes_to_the_deploying_user_and_no_address_is_in_the_repo(job):
    assert job["email_notifications"] == {"on_failure": ["${workspace.current_user.userName}"]}
    assert not re.search(r"[\w.+-]+@[\w-]+\.\w+", (ROOT / "resources" / "jobs.yml").read_text())


@pytest.mark.parametrize("key", PYTHON_TASKS)
def test_the_python_tasks_are_serverless_and_not_retried(job, key):
    task = tasks_of(job)[key]

    assert task["max_retries"] == 0
    assert task["disable_auto_optimization"] is True
    assert task["environment_key"] in {e["environment_key"] for e in job["environments"]}
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()


def arguments(job: dict, key: str, target: str) -> list[str]:
    found = []
    for argument in tasks_of(job)[key]["spark_python_task"]["parameters"]:
        for reference, value in RUN_VALUES.items():
            argument = argument.replace(reference, value)
        found.append(resolve(argument, target))
    # Nothing is left that no one would fill in.
    assert not [a for a in found if "{" in a]
    # One token per argument: schema_prefix is empty in prod.
    assert all(a.startswith("--") and "=" in a for a in found)
    return found


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_reconcile_gets_what_its_command_line_needs(job, target, prefix):
    args = reconcile.parse_args(arguments(job, "reconcile", target))

    assert (args.catalog, args.schema_prefix) == ("procurement", prefix)
    assert (args.pipeline_id, args.pipeline_state) == (PIPELINE_ID, "success")
    assert (args.job_run_id, args.job_start_ms) == (454492775927400, 1795865015297)
    assert (ROOT / args.sources_path.removeprefix("/Workspace/files/")).is_file()
    # The folder that the pipeline reads and the trigger watches.
    pipelines = load_yaml("resources/pipeline.yml")["resources"]["pipelines"]
    landing = pipelines["procurement_pipeline"]["configuration"]["procurement.landing_path"]
    assert args.landing_path == resolve(landing, target)
    assert f"{args.landing_path}/" == resolve(job["trigger"]["file_arrival"]["url"], target)


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_apply_tags_gets_what_its_command_line_needs(job, target, prefix):
    args = apply_tags.parse_args(arguments(job, "apply_tags", target))

    assert (args.catalog, args.schema_prefix) == ("procurement", prefix)
    assert (ROOT / args.sources_path.removeprefix("/Workspace/files/")).is_file()


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_notify_gets_what_its_command_line_needs(job, target):
    args = notify.parse_args(arguments(job, "notify_on_failure", target))

    assert (args.pipeline_state, args.reconcile_state) == ("success", "failed")


@pytest.mark.parametrize("key", PYTHON_TASKS)
def test_each_python_task_runs_its_entry_point(job, key):
    script = tasks_of(job)[key]["spark_python_task"]["python_file"]
    source = (ROOT / "resources" / script).resolve().read_text(encoding="utf-8")

    assert f"from {PYTHON_TASKS[key].__name__} import main" in source
