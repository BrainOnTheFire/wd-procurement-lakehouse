"""The resource tags of the bundle: cost attribution of the jobs and the pipeline."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
TARGETS = ("dev", "prod")


def tags_of(target: str) -> dict:
    return BUNDLE["targets"][target]["presets"]["tags"]


@pytest.mark.parametrize("target", TARGETS)
def test_every_target_tags_project_env_and_owner(target):
    assert set(tags_of(target)) == {"project", "env", "owner"}


@pytest.mark.parametrize("target", TARGETS)
def test_env_is_the_name_of_the_target(target):
    assert tags_of(target)["env"] == target


def test_the_tags_are_the_same_in_both_targets_except_env():
    without_env = {t: {k: v for k, v in tags_of(t).items() if k != "env"} for t in TARGETS}

    assert without_env["dev"] == without_env["prod"]


def test_the_owner_is_resolved_at_deploy_time_so_no_name_is_in_the_repo():
    assert tags_of("dev")["owner"] == "${workspace.current_user.short_name}"


def test_presets_reach_every_job_and_the_pipeline_because_none_sets_tags_itself():
    """A tag set on a resource would bypass the one place that defines them."""
    for path in (ROOT / "resources").glob("*.yml"):
        resources = yaml.safe_load(path.read_text(encoding="utf-8"))["resources"]
        for kind in ("jobs", "pipelines"):
            for name, resource in resources.get(kind, {}).items():
                assert "tags" not in resource, f"{kind}.{name} sets its own tags"
