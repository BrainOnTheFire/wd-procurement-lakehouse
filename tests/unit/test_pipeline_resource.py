"""Checks that the pipeline definition agrees with its source code and the rest of the bundle."""

import re
from pathlib import Path

import pytest
import yaml
from pipeline.sql_mv import FCT_SPEND_SQL  # tests/unit/pipeline/sql_mv.py

from procurement.ops.setup import SCHEMAS, VOLUMES
from procurement.pipeline.marts import SESSION_TIME_ZONE

ROOT = Path(__file__).parents[2]
RESOURCES = ROOT / "resources"


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def pipelines() -> dict:
    found = {}
    for path in RESOURCES.glob("*.yml"):
        found |= load_yaml(path)["resources"].get("pipelines", {})
    return found


@pytest.fixture(scope="module")
def pipeline(pipelines) -> dict:
    return pipelines["procurement_pipeline"]


def source_files(pipeline: dict) -> list[Path]:
    return [(RESOURCES / lib["file"]["path"]).resolve() for lib in pipeline["libraries"]]


def resolve(text: str, target: str) -> str:
    """Substitute bundle variables as `bundle deploy -t <target>` would."""
    bundle = load_yaml(ROOT / "databricks.yml")
    overrides = bundle["targets"][target].get("variables", {})
    for name, definition in bundle["variables"].items():
        text = text.replace(f"${{var.{name}}}", overrides.get(name, definition.get("default")))
    return text


def test_there_is_exactly_one_pipeline(pipelines):
    assert list(pipelines) == ["procurement_pipeline"]


def test_it_is_serverless_and_triggered(pipeline):
    assert pipeline["serverless"] is True
    assert pipeline["continuous"] is False
    assert "clusters" not in pipeline


def test_dev_updates_do_not_run_in_development_mode():
    # Warm development compute kept the package of its first update (architecture.md, section 3).
    # `mode: development` turns pipeline development mode on unless this preset says otherwise.
    dev = load_yaml(ROOT / "databricks.yml")["targets"]["dev"]

    assert dev["mode"] == "development"
    assert dev["presets"]["pipelines_development"] is False


def test_source_files_exist(pipeline):
    assert all(path.is_file() for path in source_files(pipeline))


# Python reads a key with spark.conf.get("..."); SQL names it as ${...}.
CONFIGURATION_KEY = {".py": r'spark\.conf\.get\("([^"]+)"\)', ".sql": r"\$\{([^}]+)\}"}


def test_code_and_definition_use_the_same_configuration_keys(pipeline):
    read = {
        key
        for path in source_files(pipeline)
        for key in re.findall(CONFIGURATION_KEY[path.suffix], path.read_text(encoding="utf-8"))
    }

    # `spark.*` entries are settings for the engine; the code does not read them.
    assert read == {key for key in pipeline["configuration"] if not key.startswith("spark.")}


def test_every_layer_is_a_source_file_of_the_pipeline(pipeline):
    names = [path.name for path in source_files(pipeline)]

    # Gold is gold.py and fct_spend.sql. package.py is not a layer: it records which package
    # code the update ran.
    assert names == ["bronze.py", "silver.py", "gold.py", "fct_spend.sql", "package.py"]


def test_the_only_sql_source_is_the_one_the_local_tests_read(pipeline):
    assert [path for path in source_files(pipeline) if path.suffix == ".sql"] == [FCT_SPEND_SQL]


def test_the_session_time_zone_is_pinned_to_the_one_of_the_local_tests(pipeline):
    assert SESSION_TIME_ZONE == "UTC"
    assert pipeline["configuration"]["spark.sql.session.timeZone"] == SESSION_TIME_ZONE
    assert [key for key in pipeline["configuration"] if key.startswith("spark.")] == [
        "spark.sql.session.timeZone"
    ]


def test_sources_file_is_part_of_the_uploaded_project(pipeline):
    path = pipeline["configuration"]["procurement.sources_path"]

    assert path.startswith("${workspace.file_path}/")
    assert (ROOT / path.removeprefix("${workspace.file_path}/")).is_file()


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_publishes_to_the_bronze_schema_of_the_target(pipeline, target, prefix):
    assert "bronze" in SCHEMAS
    assert resolve(pipeline["catalog"], target) == "procurement"
    assert resolve(pipeline["schema"], target) == f"{prefix}bronze"


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_publishes_to_the_silver_schema_of_the_target(pipeline, target, prefix):
    assert "silver" in SCHEMAS
    silver = pipeline["configuration"]["procurement.silver_schema"]

    assert resolve(silver, target) == f"procurement.{prefix}silver"


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_publishes_to_the_gold_schema_of_the_target(pipeline, target, prefix):
    assert "gold" in SCHEMAS
    gold = pipeline["configuration"]["procurement.gold_schema"]

    assert resolve(gold, target) == f"procurement.{prefix}gold"


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_records_the_package_in_the_ops_schema_of_the_target(pipeline, target, prefix):
    assert "ops" in SCHEMAS
    ops = pipeline["configuration"]["procurement.ops_schema"]

    assert resolve(ops, target) == f"procurement.{prefix}ops"


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_reads_the_volume_that_generate_data_writes_to(pipeline, target):
    job = load_yaml(RESOURCES / "jobs.yml")["resources"]["jobs"]["generate_data"]
    (task,) = job["tasks"]
    parameters = task["spark_python_task"]["parameters"]
    written = parameters[parameters.index("--output") + 1]
    landing = pipeline["configuration"]["procurement.landing_path"]

    assert "landing" in VOLUMES
    assert resolve(landing, target) == resolve(written, target)
