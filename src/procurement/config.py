"""Load and validate the source metadata in conf/sources.yml. Pure Python, no Spark."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

FORMATS = ("csv", "json", "xml", "parquet")
TEXT_FORMATS = ("csv", "json", "xml")  # read as strings (docs/architecture.md section 5)
LOAD_TYPES = ("scd2", "scd1", "snapshot")
# Metadata column added by bronze, for sources without `updated_at`.
FILE_TIME_COLUMN = "_file_modification_time"

REQUIRED_FIELDS = ("format", "schema", "keys", "load_type", "sequence_by")
OPTIONAL_FIELDS = (
    "reader_options",
    "rename",
    "types",
    "optional_columns",
    "track_history_columns",
    "rules",
    "foreign_keys",
)
# Reason codes that sources.yml may use in `rules`; rules.py generates the other ones.
RULE_CODES = ("BAD_ENUM", "OUT_OF_RANGE", "RULE_VIOLATION")

# Source names become table names and folder names.
SOURCE_NAME = re.compile(r"[a-z][a-z0-9_]*")
SILVER_NAME = SOURCE_NAME
# Types that silver may cast a text column to. A column without an entry stays as bronze has it.
SILVER_TYPE = re.compile(r"INT|BIGINT|BOOLEAN|DATE|TIMESTAMP|DECIMAL\(\d+,\d+\)")


class ConfigError(ValueError):
    """The source metadata is invalid."""


# --- schema strings -----------------------------------------------------------------------


@dataclass(frozen=True)
class Field:
    name: str
    type: "DataType"


@dataclass(frozen=True)
class DataType:
    """A scalar such as STRING or DECIMAL(18,2), a STRUCT with fields, or an ARRAY."""

    name: str
    fields: tuple[Field, ...] = ()
    element: "DataType | None" = None

    def leaves(self) -> list[str]:
        """Names of the scalar types inside this type, itself included if it is a scalar."""
        if self.element:
            return self.element.leaves()
        if self.fields:
            return [leaf for field in self.fields for leaf in field.type.leaves()]
        return [self.name]


_TOKEN = re.compile(r"\s*([A-Za-z_][A-Za-z0-9_]*|\d+|[<>(),:])")


class _SchemaParser:
    """The part of Spark's DDL schema syntax that sources.yml uses."""

    def __init__(self, text: str):
        text = text.strip()
        self.tokens: list[str] = []
        position = 0
        while position < len(text):
            match = _TOKEN.match(text, position)
            if not match:
                raise ConfigError(f"unexpected character in schema at: {text[position:]!r}")
            self.tokens.append(match.group(1))
            position = match.end()
        self.index = 0

    def peek(self) -> str | None:
        return self.tokens[self.index] if self.index < len(self.tokens) else None

    def take(self, expected: str | None = None) -> str:
        token = self.peek()
        if token is None or (expected is not None and token != expected):
            raise ConfigError(f"invalid schema: expected {expected or 'more text'}, got {token!r}")
        self.index += 1
        return token

    def name(self) -> str:
        token = self.take()
        if not (token[0].isalpha() or token[0] == "_"):
            raise ConfigError(f"invalid schema: expected a name, got {token!r}")
        return token

    def number(self) -> str:
        token = self.take()
        if not token.isdigit():
            raise ConfigError(f"invalid schema: expected a number, got {token!r}")
        return token

    def fields(self, separator: str | None) -> tuple[Field, ...]:
        """`name TYPE, ...` at the top level, `name: TYPE, ...` inside a STRUCT."""
        fields: list[Field] = []
        while True:
            name = self.name()
            if separator:
                self.take(separator)
            fields.append(Field(name, self.data_type()))
            if self.peek() != ",":
                break
            self.take(",")
        # Spark compares column names without case by default.
        names = [field.name.lower() for field in fields]
        if len(names) != len(set(names)):
            raise ConfigError(f"duplicate column in schema: {[f.name for f in fields]}")
        return tuple(fields)

    def data_type(self) -> DataType:
        name = self.name().upper()
        if name == "STRUCT":
            self.take("<")
            fields = self.fields(":")
            self.take(">")
            return DataType(name, fields=fields)
        if name == "ARRAY":
            self.take("<")
            element = self.data_type()
            self.take(">")
            return DataType(name, element=element)
        if self.peek() == "(":
            self.take("(")
            arguments = [self.number()]
            while self.peek() == ",":
                self.take(",")
                arguments.append(self.number())
            self.take(")")
            name = f"{name}({','.join(arguments)})"
        return DataType(name)


def parse_schema(text: str) -> tuple[Field, ...]:
    parser = _SchemaParser(text)
    fields = parser.fields(separator=None)
    if parser.peek() is not None:
        raise ConfigError(f"invalid schema: unexpected {parser.peek()!r}")
    return fields


# --- sources ------------------------------------------------------------------------------


@dataclass(frozen=True)
class SourceConfig:
    name: str
    format: str
    schema: str  # DDL string, passed to Spark as it is
    keys: tuple[str, ...]
    load_type: str
    sequence_by: str
    reader_options: Mapping[str, object]
    rename: Mapping[str, str]  # bronze path -> silver column
    track_history_columns: tuple[str, ...]
    rules: Mapping[str, str]  # reason code -> SQL predicate
    foreign_keys: Mapping[str, str]  # silver column -> referenced source
    types: Mapping[str, str]  # silver column -> type that silver casts the text to
    optional_columns: tuple[str, ...]  # may be empty; every other column is required

    @property
    def fields(self) -> tuple[Field, ...]:
        return parse_schema(self.schema)

    @property
    def columns(self) -> tuple["SilverColumn", ...]:
        return map_columns(self.fields, self.rename)

    @property
    def silver_columns(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)


@dataclass(frozen=True)
class SilverColumn:
    """A column of silver and the place in bronze it comes from."""

    name: str
    path: tuple[str, ...]  # a column name, followed by field names for a nested field
    type: DataType  # as bronze reads it


def map_columns(fields: tuple[Field, ...], rename: Mapping[str, str]) -> tuple[SilverColumn, ...]:
    """Columns after `rename`, in the order of the schema.

    A renamed field of a STRUCT becomes a column of its own; the STRUCT stays only while
    some of its fields are not renamed. Fields inside an ARRAY cannot be renamed.
    """
    unused = set(rename)
    columns: list[SilverColumn] = []

    def visit(field: Field, path: tuple[str, ...]) -> bool:
        """Add the columns that come from `field`; True if it was moved out completely."""
        dotted = ".".join(path)
        if dotted in rename:
            unused.discard(dotted)
            columns.append(SilverColumn(rename[dotted], path, field.type))
            return True
        if field.type.name != "STRUCT":
            return False
        return all([visit(child, (*path, child.name)) for child in field.type.fields])

    for field in fields:
        if not visit(field, (field.name,)):
            columns.append(SilverColumn(field.name, (field.name,), field.type))

    if unused:
        raise ConfigError(f"rename refers to paths that are not in the schema: {sorted(unused)}")
    invalid = [name for name in rename.values() if not SILVER_NAME.fullmatch(str(name))]
    if invalid:
        raise ConfigError(f"rename targets must be snake_case: {invalid}")
    names = [column.name for column in columns]
    if len(names) != len(set(names)):
        raise ConfigError(f"rename produces duplicate columns: {names}")
    return tuple(columns)


def _string_list(block: Mapping, field: str) -> tuple[str, ...]:
    value = block.get(field, [])
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ConfigError(f"{field} must be a list of names")
    if len(value) != len(set(value)):
        raise ConfigError(f"{field} has duplicates: {value}")
    return tuple(value)


def _mapping(block: Mapping, field: str) -> dict:
    value = block.get(field, {})
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ConfigError(f"{field} must be a mapping with text keys")
    return dict(value)


def _parse_source(name: str, block: object) -> SourceConfig:
    if not SOURCE_NAME.fullmatch(str(name)):
        raise ConfigError("source names must be snake_case")
    if not isinstance(block, dict):
        raise ConfigError("the source block must be a mapping")
    missing = [field for field in REQUIRED_FIELDS if field not in block]
    if missing:
        raise ConfigError(f"missing fields: {missing}")
    unknown = sorted(set(block) - set(REQUIRED_FIELDS) - set(OPTIONAL_FIELDS))
    if unknown:
        raise ConfigError(f"unknown fields: {unknown}")

    if block["format"] not in FORMATS:
        raise ConfigError(f"format must be one of {FORMATS}, got {block['format']!r}")
    if block["load_type"] not in LOAD_TYPES:
        raise ConfigError(f"load_type must be one of {LOAD_TYPES}, got {block['load_type']!r}")
    for field in ("schema", "sequence_by"):
        if not isinstance(block[field], str):
            raise ConfigError(f"{field} must be text")

    source = SourceConfig(
        name=name,
        format=block["format"],
        schema=block["schema"].strip(),
        keys=_string_list(block, "keys"),
        load_type=block["load_type"],
        sequence_by=block["sequence_by"],
        reader_options=_mapping(block, "reader_options"),
        rename=_mapping(block, "rename"),
        track_history_columns=_string_list(block, "track_history_columns"),
        rules=_mapping(block, "rules"),
        foreign_keys=_mapping(block, "foreign_keys"),
        types=_mapping(block, "types"),
        optional_columns=_string_list(block, "optional_columns"),
    )
    _check_source(source)
    return source


def _check_source(source: SourceConfig) -> None:
    if source.format in TEXT_FORMATS:
        typed = sorted(
            {leaf for field in source.fields for leaf in field.type.leaves() if leaf != "STRING"}
        )
        if typed:
            raise ConfigError(f"{source.format} columns must all be STRING, found {typed}")
    if source.format == "xml" and "rowTag" not in source.reader_options:
        raise ConfigError("xml needs reader_options.rowTag")

    columns = set(source.silver_columns)
    references = {
        "keys": source.keys,
        "track_history_columns": source.track_history_columns,
        "foreign_keys": tuple(source.foreign_keys),
        "types": tuple(source.types),
        "optional_columns": source.optional_columns,
    }
    for field, names in references.items():
        unknown = [name for name in names if name not in columns]
        if unknown:
            raise ConfigError(f"{field} refers to unknown columns: {unknown}")
    if not source.keys:
        raise ConfigError("keys must not be empty")
    if source.sequence_by not in columns | {FILE_TIME_COLUMN}:
        raise ConfigError(f"sequence_by refers to an unknown column: {source.sequence_by!r}")

    if (source.load_type == "scd2") != bool(source.track_history_columns):
        raise ConfigError("track_history_columns is required for scd2 and only allowed there")
    not_trackable = set(source.track_history_columns) & {*source.keys, source.sequence_by}
    if not_trackable:
        raise ConfigError(f"keys and sequence_by cannot be tracked: {sorted(not_trackable)}")

    optional_keys = sorted(set(source.optional_columns) & {*source.keys, source.sequence_by})
    if optional_keys:
        raise ConfigError(f"keys and sequence_by cannot be optional: {optional_keys}")
    _check_types(source)

    for code, predicate in source.rules.items():
        if code not in RULE_CODES or not isinstance(predicate, str) or not predicate:
            raise ConfigError(f"rules map one of {RULE_CODES} to a SQL predicate, got {code!r}")


def _check_types(source: SourceConfig) -> None:
    if source.types and source.format not in TEXT_FORMATS:
        raise ConfigError(f"types are only for text formats; {source.format} keeps its own types")
    bronze_types = {column.name: column.type.name for column in source.columns}
    for column, silver_type in source.types.items():
        if bronze_types[column] != "STRING":
            raise ConfigError(f"types can only cast STRING columns, not {column!r}")
        if not isinstance(silver_type, str) or not SILVER_TYPE.fullmatch(silver_type):
            raise ConfigError(f"unsupported type for {column!r}: {silver_type!r}")


def parse_sources(raw: object) -> dict[str, SourceConfig]:
    """Validate the parsed YAML. Sources keep the order of the file."""
    if not isinstance(raw, dict) or not raw:
        raise ConfigError("the configuration must be a non-empty mapping of sources")
    sources = {}
    for name, block in raw.items():
        try:
            sources[name] = _parse_source(name, block)
        except ConfigError as error:
            raise ConfigError(f"source {name!r}: {error}") from error
    for source in sources.values():
        unknown = sorted({t for t in source.foreign_keys.values() if t not in sources})
        if unknown:
            raise ConfigError(f"source {source.name!r}: foreign keys to unknown sources {unknown}")
        composite = sorted({t for t in source.foreign_keys.values() if len(sources[t].keys) != 1})
        if composite:
            raise ConfigError(
                f"source {source.name!r}: foreign keys need a single-column key in {composite}"
            )
    return sources


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects repeated keys; by default the last one silently wins."""

    def construct_mapping(self, node, deep=False):
        keys = [self.construct_object(key, deep=deep) for key, _ in node.value]
        repeated = sorted({str(key) for key in keys if keys.count(key) > 1})
        if repeated:
            raise ConfigError(f"repeated keys in YAML: {repeated}")
        return super().construct_mapping(node, deep=deep)


def load_sources(path: str | Path) -> dict[str, SourceConfig]:
    text = Path(path).read_text(encoding="utf-8")
    return parse_sources(yaml.load(text, Loader=_UniqueKeyLoader))
