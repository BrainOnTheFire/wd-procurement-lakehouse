"""The reader of pipeline SQL files, and the definition in fct_spend.sql.

What the query of fct_spend returns is covered by tests/unit/test_marts_spark.py.
"""

import re

import pytest

from procurement.pipeline import marts

from . import sql_mv

VALID = """-- A comment.

CREATE MATERIALIZED VIEW ${a.schema}.t (
  CONSTRAINT first EXPECT (x IS NOT NULL),
  CONSTRAINT second EXPECT (coalesce(y, 0) > (1))
)
COMMENT 'Text.'
CLUSTER BY (x, y)
AS
SELECT x, y
FROM ${b.schema}.s
"""


def test_a_valid_file_is_split_into_its_parts():
    view = sql_mv.parse(VALID)

    assert view == sql_mv.SqlMaterializedView(
        name="${a.schema}.t",
        expectations={"first": "x IS NOT NULL", "second": "coalesce(y, 0) > (1)"},
        comment="Text.",
        cluster_by=("x", "y"),
        query="SELECT x, y\nFROM ${b.schema}.s",
    )


@pytest.mark.parametrize(
    ("old", "new"),
    [
        # An expectation that drops or fails is not the behavior the reader returns.
        ("(x IS NOT NULL),", "(x IS NOT NULL) ON VIOLATION DROP ROW,"),
        ("(coalesce(y, 0) > (1))\n", "(coalesce(y, 0) > (1)) ON VIOLATION FAIL UPDATE\n"),
        # A clause the reader does not know.
        ("CLUSTER BY (x, y)", "CLUSTER BY (x, y)\nTBLPROPERTIES ('a' = 'b')"),
        ("CLUSTER BY (x, y)", "CLUSTER BY AUTO"),
        # Another layout of known clauses.
        ("COMMENT 'Text.'\nCLUSTER BY (x, y)", "CLUSTER BY (x, y)\nCOMMENT 'Text.'"),
        ("CLUSTER BY (x, y)", "CLUSTER BY (x,y)"),
        ("  CONSTRAINT first", "    CONSTRAINT first"),
        # Not one line `AS`, or not one SELECT after it.
        ("\nAS\n", "\nAS SELECT 1\n"),
        ("FROM ${b.schema}.s", "FROM ${b.schema}.s\nAS\nSELECT 2"),
        ("SELECT x, y", "WITH q AS (SELECT 1) INSERT"),
    ],
)
def test_anything_else_fails(old, new):
    assert old in VALID

    with pytest.raises(ValueError):
        sql_mv.parse(VALID.replace(old, new))


def test_parameters_are_replaced_and_an_unknown_one_fails():
    assert sql_mv.substitute("${a.b}.t JOIN ${c}", {"a.b": "x.y", "c": "z"}) == "x.y.t JOIN z"
    with pytest.raises(KeyError):
        sql_mv.substitute("${a.b}.t", {})


# fct_spend.sql


@pytest.fixture(scope="module")
def fct_spend():
    return sql_mv.read()


def test_fct_spend_is_published_to_the_gold_schema_of_the_configuration(fct_spend):
    assert fct_spend.name == "${procurement.gold_schema}.fct_spend"


def test_fct_spend_expectations_only_warn(fct_spend):
    """As expect_all did in Python: the reader rejects any ON VIOLATION, so these keep rows."""
    assert fct_spend.expectations == {
        "supplier_version_found": "supplier_version_start IS NOT NULL",
        "cost_center_version_found": "po_id IS NULL OR cost_center_version_start IS NOT NULL",
        "exchange_rate_found": "rate_to_usd IS NOT NULL",
    }


def test_fct_spend_is_clustered_by_explicit_keys(fct_spend):
    # Not AUTO: predictive optimization picks AUTO keys from query history, and there is little.
    assert fct_spend.cluster_by == ("invoice_date", "supplier_id")


def test_fct_spend_keeps_its_comment(fct_spend):
    assert fct_spend.comment == (
        "One row per invoice, with supplier and cost center as of the business date, in USD."
    )


def test_fct_spend_reads_silver_only_through_the_configuration(fct_spend):
    tables = re.findall(r"\b(?:FROM|JOIN)\s+(\S+)", fct_spend.query)

    assert tables == [
        "${procurement.silver_schema}.supplier_invoice",
        "${procurement.silver_schema}.supplier",
        "${procurement.silver_schema}.payment_terms",
        "${procurement.silver_schema}.purchase_order",
        "${procurement.silver_schema}.cost_center",
        "${procurement.silver_schema}.exchange_rate",
        marts.TIME_ZONE_GUARD_VIEW,
    ]
    # No catalog or schema written out: dev and prod run the same file.
    without_parameters = re.sub(r"\$\{[^}]+\}", "", fct_spend.query)
    assert "procurement" not in without_parameters
    assert "silver" not in without_parameters


def test_fct_spend_cross_joins_the_time_zone_guard_so_that_it_runs(fct_spend):
    """Lakeflow does not evaluate the expectations of a view that no table reads."""
    assert fct_spend.query.endswith(f"CROSS JOIN {marts.TIME_ZONE_GUARD_VIEW}")
    assert "tz" not in re.findall(r"\w+", fct_spend.query)  # its column is not selected
