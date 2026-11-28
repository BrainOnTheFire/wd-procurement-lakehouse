"""Checks that the CD workflow agrees with the bundle, and keeps its safety rules.

It cannot run the workflow: only GitHub does.
"""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]
SECRETS = {"DATABRICKS_HOST", "DATABRICKS_TOKEN"}
PAUSE_VARIABLE = "ingest_trigger_pause_status"
LINE_CONTINUATION = re.compile(r"\\\n\s*")


def load_yaml(path: str) -> dict:
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def triggers(workflow: dict) -> dict:
    # YAML 1.1, which PyYAML follows, reads the key `on` as the boolean True.
    return workflow[True]


@pytest.fixture(scope="module")
def cd() -> dict:
    return load_yaml(".github/workflows/cd.yml")


@pytest.fixture(scope="module")
def ci() -> dict:
    return load_yaml(".github/workflows/ci.yml")


@pytest.fixture(scope="module")
def jobs() -> dict:
    return load_yaml("resources/jobs.yml")["resources"]["jobs"]


@pytest.fixture(scope="module")
def deploy(cd) -> dict:
    return cd["jobs"]["deploy"]


def scripts(job: dict) -> list[str]:
    return [step["run"] for step in job["steps"] if "run" in step]


def commands(job: dict) -> list[str]:
    """The script lines that reach the workspace, in order, with continued lines joined."""
    lines = [
        line.strip()
        for script in scripts(job)
        for line in LINE_CONTINUATION.sub("", script).splitlines()
    ]
    return [line for line in lines if re.search(r"databricks (?!-)\w+ |deployed_package", line)]


def step_that_runs(job: dict, text: str) -> dict:
    (step,) = [step for step in job["steps"] if text in step.get("run", "")]
    return step


def test_it_runs_on_a_push_to_main_or_by_hand_only(cd):
    assert set(triggers(cd)) == {"push", "workflow_dispatch"}
    assert triggers(cd)["push"]["branches"] == ["main"]


def test_a_docs_only_merge_uses_no_quota(cd):
    assert triggers(cd)["push"]["paths-ignore"] == ["**.md", "docs/**"]


def test_a_run_by_hand_from_another_branch_deploys_nothing(deploy):
    assert deploy["if"] == "github.ref == 'refs/heads/main'"


def test_the_trigger_can_be_unpaused_by_hand_and_is_paused_otherwise(cd, deploy):
    choice = triggers(cd)["workflow_dispatch"]["inputs"]["trigger_pause_status"]

    assert (choice["type"], choice["default"]) == ("choice", "PAUSED")
    assert choice["options"] == ["PAUSED", "UNPAUSED"]
    step = step_that_runs(deploy, "bundle deploy")
    # A push has no inputs.
    assert step["env"]["PAUSE_STATUS"] == "${{ inputs.trigger_pause_status || 'PAUSED' }}"
    assert f'--var "{PAUSE_VARIABLE}=$PAUSE_STATUS"' in step["run"]
    assert PAUSE_VARIABLE in load_yaml("databricks.yml")["variables"]


def test_checks_pass_before_anything_is_deployed(cd, ci, deploy):
    assert cd["jobs"]["checks"] == {"uses": "./.github/workflows/ci.yml", "secrets": "inherit"}
    assert deploy["needs"] == "checks"
    assert {"workflow_call", "pull_request"} <= set(triggers(ci))


def test_one_deploy_at_a_time_and_none_is_cancelled(cd):
    assert cd["concurrency"] == {"group": "cd-prod", "cancel-in-progress": False}


def test_it_cannot_write_to_the_repository_and_does_not_run_forever(cd, deploy):
    assert cd["permissions"] == {"contents": "read"}
    assert deploy["timeout-minutes"] == 30


def test_it_deploys_sets_up_ingests_and_then_smokes_prod(deploy):
    call = r"databricks bundle (?:deploy|run \S+) -t \w+|deployed_package --target \w+"

    found = [re.findall(call, line) for line in commands(deploy)]

    # One known call per line, and no other call to the workspace.
    assert found == [
        ["databricks bundle deploy -t prod"],
        ["databricks bundle run setup -t prod"],
        ["databricks bundle run procurement_ingest -t prod"],
        ["deployed_package --target prod"],
        ["databricks bundle run smoke -t prod"],
    ]


def test_it_forces_nothing_and_generates_no_data(deploy):
    text = "\n".join(scripts(deploy))

    for flag in ("--auto-approve", "--force", "--full-refresh", "generate_data", "destroy"):
        assert flag not in text


def test_the_jobs_it_runs_exist_and_take_its_parameters(deploy, jobs):
    text = "\n".join(commands(deploy))

    assert set(re.findall(r"bundle run (\S+)", text)) <= set(jobs)
    (parameter,) = re.findall(r'--params "(\w+)=', text)
    assert parameter in {p["name"] for p in jobs["smoke"]["parameters"]}


def test_smoke_gets_the_hash_of_the_deployed_wheel(deploy):
    hashing = step_that_runs(deploy, "deployed_package")
    smoke = step_that_runs(deploy, "bundle run smoke")

    assert hashing["id"] == "package"
    # Assigned first: a failure inside `echo "$(...)"` would not fail the step.
    assert 'hash="$(uv run --locked python -m' in hashing["run"]
    assert 'echo "hash=$hash" >> "$GITHUB_OUTPUT"' in hashing["run"]
    assert smoke["env"]["EXPECTED_HASH"] == "${{ steps.package.outputs.hash }}"
    assert '--params "expected_content_hash=$EXPECTED_HASH"' in smoke["run"]


def test_no_step_runs_after_a_failed_one(deploy):
    assert not [s for s in deploy["steps"] if "if" in s or "continue-on-error" in s]


def test_expressions_reach_scripts_through_the_environment_only(deploy):
    assert not [s for s in scripts(deploy) if "${{" in s]


def test_only_the_steps_that_reach_the_workspace_get_the_secrets(cd, deploy):
    assert "env" not in cd and "env" not in deploy
    for step in deploy["steps"]:
        secrets = {name for name, value in step.get("env", {}).items() if "secrets." in value}
        expected = SECRETS if commands({"steps": [step]}) else set()
        assert secrets == expected, step.get("name", step)


def test_it_uses_the_same_action_and_cli_versions_as_ci(ci, deploy):
    def actions(workflow_jobs) -> dict:
        return {
            step["uses"]: step.get("with")
            for job in workflow_jobs
            for step in job.get("steps", [])
            if "uses" in step
        }

    in_ci = actions(ci["jobs"].values())
    for action, settings in actions([deploy]).items():
        assert action in in_ci
        assert settings == in_ci[action]
