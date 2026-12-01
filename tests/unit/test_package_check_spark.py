"""The recorded row and the stage 7a SQL check, run by a local Spark session.

Skipped when Java is not available; CI installs it.
"""

from datetime import datetime
from pathlib import Path

import pytest

from procurement.build_info import UNBUILT, BuildInfo
from procurement.ops.merge import sql_literal
from procurement.ops.smoke_checks import SmokeTables, check_package
from procurement.pipeline.package_record import record_query

pytestmark = pytest.mark.spark  # skipped without Java (tests/unit/conftest.py)

CHECK_FILE = Path(__file__).parents[1] / "integration" / "stage7a_package_checks.sql"
TABLE = "procurement.dev_ops.pipeline_package"
VIEW = "pipeline_package_under_test"
HASH, OTHER_HASH = "a" * 64, "c" * 64
BUILD = BuildInfo(HASH, "b" * 40, True, "2026-11-28T10:00:00+00:00")


def record(spark, info: BuildInfo = BUILD):
    return spark.sql(record_query(info, "0.1.0"))


def check(spark, recorded, expected: str):
    recorded.createOrReplaceTempView(VIEW)
    lines = CHECK_FILE.read_text(encoding="utf-8").splitlines()
    query = "\n".join(line for line in lines if not line.startswith("--"))
    assert TABLE in query
    (row,) = spark.sql(
        query.replace(TABLE, VIEW).strip().rstrip(";"),
        args={"expected_content_hash": expected},
    ).collect()
    return row


def test_the_recorded_row_holds_the_build_information(spark):
    (row,) = record(spark).collect()

    values = row.asDict()
    assert isinstance(values.pop("recorded_at"), datetime)
    assert values == {
        "content_hash": HASH,
        "git_sha": "b" * 40,
        "git_dirty": True,
        "built_at": BUILD.built_at,
        "package_version": "0.1.0",
    }


def test_unknown_git_state_is_a_null_boolean(spark):
    frame = record(spark, UNBUILT)

    assert dict(frame.dtypes)["git_dirty"] == "boolean"
    assert frame.collect()[0]["git_dirty"] is None


def test_text_values_are_quoted_as_literals(spark):
    odd = "it's a \\ test"

    assert record(spark, BuildInfo(HASH, odd, None, odd)).collect()[0]["git_sha"] == odd


def test_ok_when_the_recorded_hash_is_the_expected_one(spark):
    row = check(spark, record(spark), HASH)

    assert row["result"] == "OK"
    assert row["recorded_content_hash"] == HASH


def test_not_ok_when_the_recorded_hash_differs(spark):
    row = check(spark, record(spark), OTHER_HASH)

    assert row["result"] == "NOT OK"
    assert (row["expected_content_hash"], row["recorded_content_hash"]) == (OTHER_HASH, HASH)


def test_not_ok_without_a_row(spark):
    row = check(spark, record(spark).limit(0), HASH)

    assert (row["result"], row["recorded_rows"]) == ("NOT OK", 0)


def test_not_ok_with_more_than_one_row(spark):
    row = check(spark, record(spark).union(record(spark)), HASH)

    assert (row["result"], row["recorded_rows"]) == ("NOT OK", 2)


@pytest.mark.parametrize("value", ["unbuilt", "", "A" * 64, "a" * 63])
def test_not_ok_for_a_value_that_is_not_a_hash_even_if_it_is_expected(spark, value):
    recorded = record(spark, BuildInfo(value, "unknown", None, "unknown"))

    assert check(spark, recorded, value)["result"] == "NOT OK"


# The rule exists twice: in the SQL file, run by hand, and in the smoke job. Both get the same rows.
@pytest.mark.parametrize(
    ("hashes", "expected", "ok"),
    [
        pytest.param((HASH,), HASH, True, id="the expected hash"),
        pytest.param((HASH,), OTHER_HASH, False, id="another hash"),
        pytest.param((), HASH, False, id="no row"),
        pytest.param((HASH, HASH), HASH, False, id="two rows"),
        pytest.param((None,), HASH, False, id="a NULL hash"),
        pytest.param(("unbuilt",), "unbuilt", False, id="unbuilt, also expected"),
        pytest.param(("A" * 64,), "A" * 64, False, id="upper case, also expected"),
        pytest.param(("a" * 63,), "a" * 63, False, id="too short, also expected"),
    ],
)
def test_the_sql_check_and_the_smoke_check_agree(spark, hashes, expected, ok):
    recorded = record(spark).limit(0)
    for value in hashes:
        recorded = recorded.union(
            record(spark).selectExpr(
                f"CAST({sql_literal(value)} AS STRING) AS content_hash", "* EXCEPT (content_hash)"
            )
        )
    sql_ok = check(spark, recorded, expected)["result"] == "OK"  # also registers VIEW
    tables = SmokeTables(VIEW, {}, "unused", "unused", "unused")
    smoke_ok, detail = check_package(spark.sql, tables, expected)

    assert (sql_ok, smoke_ok) == (ok, ok), detail
