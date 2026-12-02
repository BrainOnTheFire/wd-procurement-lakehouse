"""Reads a pipeline SQL file that defines one materialized view, so local Spark can run its query.

`CREATE MATERIALIZED VIEW` runs only inside a pipeline. The file has a fixed layout instead of a
grammar, and `read` checks it:

    -- comment lines
    CREATE MATERIALIZED VIEW <name> (
      CONSTRAINT <name> EXPECT (<predicate>),
      ...
    )
    COMMENT '<text>'
    CLUSTER BY (<column>, ...)
    AS
    <query>

The header is the text above the one line `AS`. It is parsed, rendered again from the parsed
parts and compared with the original: anything the parser does not know, such as
`ON VIOLATION`, fails instead of being skipped. The query is not parsed at all.
"""

import re
from dataclasses import dataclass
from pathlib import Path

# A test helper, not shipped in the wheel. The SQL file itself is a pipeline source in src/.
PIPELINE_DIRECTORY = Path(__file__).parents[3] / "src" / "procurement" / "pipeline"
FCT_SPEND_SQL = PIPELINE_DIRECTORY / "fct_spend.sql"

_HEADER = re.compile(
    r"CREATE MATERIALIZED VIEW (?P<name>\S+) \(\n"
    r"(?P<constraints>.*)\n"
    r"\)\n"
    r"COMMENT '(?P<comment>[^']*)'\n"
    r"CLUSTER BY \((?P<cluster_by>[^)]*)\)",
    re.DOTALL,
)
_CONSTRAINT = re.compile(r"  CONSTRAINT (?P<name>\w+) EXPECT \((?P<predicate>.*)\),?")


@dataclass(frozen=True)
class SqlMaterializedView:
    name: str  # as written, with the ${...} configuration parameters
    expectations: dict[str, str]  # name -> predicate; all warn only
    comment: str
    cluster_by: tuple[str, ...]
    query: str


def render_header(view: SqlMaterializedView) -> str:
    constraints = ",\n".join(
        f"  CONSTRAINT {name} EXPECT ({predicate})" for name, predicate in view.expectations.items()
    )
    return (
        f"CREATE MATERIALIZED VIEW {view.name} (\n{constraints}\n)\n"
        f"COMMENT '{view.comment}'\n"
        f"CLUSTER BY ({', '.join(view.cluster_by)})"
    )


def parse(text: str) -> SqlMaterializedView:
    lines = text.splitlines()
    while lines and (not lines[0].strip() or lines[0].startswith("--")):
        lines.pop(0)
    splits = [index for index, line in enumerate(lines) if line == "AS"]
    if len(splits) != 1:
        raise ValueError(f"expected exactly one line 'AS', found {len(splits)}")
    header = "\n".join(lines[: splits[0]])
    query = "\n".join(lines[splits[0] + 1 :]).strip()

    match = _HEADER.fullmatch(header)
    if not match:
        raise ValueError(f"unexpected header layout:\n{header}")
    expectations = {}
    for line in match["constraints"].split("\n"):
        constraint = _CONSTRAINT.fullmatch(line)
        if not constraint:
            raise ValueError(f"unexpected constraint line: {line!r}")
        expectations[constraint["name"]] = constraint["predicate"]
    view = SqlMaterializedView(
        name=match["name"],
        expectations=expectations,
        comment=match["comment"],
        cluster_by=tuple(column.strip() for column in match["cluster_by"].split(",")),
        query=query,
    )
    if render_header(view) != header:
        raise ValueError(f"header does not round-trip:\n{header}")
    if not query.upper().startswith("SELECT"):
        raise ValueError("the query must be one SELECT")
    return view


def read(path: Path = FCT_SPEND_SQL) -> SqlMaterializedView:
    return parse(path.read_text(encoding="utf-8"))


def substitute(text: str, configuration: dict[str, str]) -> str:
    """Replaces `${key}` as the pipeline does with its configuration. Unknown keys fail."""

    def value(match: re.Match) -> str:
        return configuration[match[1]]

    return re.sub(r"\$\{([^}]+)\}", value, text)
