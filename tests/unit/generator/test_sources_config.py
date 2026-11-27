"""conf/sources.yml describes the files that the generator really writes."""

from pathlib import Path

import pyarrow as pa
import pytest

from procurement.config import DataType, load_sources
from procurement.generator.config import SOURCES
from procurement.generator.run import generate
from procurement.generator.writers import PAYMENT_SCHEMA, XML_ELEMENTS, XML_ROW_TAG

from .file_checks import read_records

CONFIG = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")


@pytest.fixture(scope="module")
def day0(tmp_path_factory) -> tuple[Path, dict]:
    output = tmp_path_factory.mktemp("day0")
    return output, generate(output, "small", 42, 0)


def assert_shape(value: object, data_type: DataType, path: str) -> None:
    """Nested objects and arrays have exactly the declared fields, in the declared order."""
    if data_type.name == "STRUCT":
        assert list(value) == [f.name for f in data_type.fields], path
        for field in data_type.fields:
            assert_shape(value[field.name], field.type, f"{path}.{field.name}")
    elif data_type.name == "ARRAY":
        for item in value:
            assert_shape(item, data_type.element, path)
    else:
        assert not isinstance(value, dict | list), path


def test_same_sources():
    assert set(CONFIG) == set(SOURCES)


@pytest.mark.parametrize("name", SOURCES)
def test_columns_and_keys(name):
    source, generated = CONFIG[name], SOURCES[name]
    columns = [XML_ELEMENTS[c] if name == "supplier_invoice" else c for c in generated.columns]

    # Order matters: it is also the column order of the CSV files.
    assert [field.name for field in source.fields] == columns
    assert source.keys == generated.key


@pytest.mark.parametrize("name", SOURCES)
def test_format(name):
    extension = SOURCES[name].extension

    assert CONFIG[name].format == ("json" if extension == "jsonl" else extension)
    # Only a file that is one JSON array is read with multiLine.
    assert CONFIG[name].reader_options.get("multiLine", False) == (extension == "json")


def test_xml_rename_gives_the_silver_names():
    source = CONFIG["supplier_invoice"]

    assert dict(source.rename) == {element: column for column, element in XML_ELEMENTS.items()}
    assert source.reader_options["rowTag"] == XML_ROW_TAG


def test_parquet_types():
    spark_types = {
        pa.string(): "STRING",
        pa.date32(): "DATE",
        pa.decimal128(18, 2): "DECIMAL(18,2)",
    }

    assert [(f.name, f.type.name) for f in CONFIG["invoice_payment"].fields] == [
        (f.name, spark_types[f.type]) for f in PAYMENT_SCHEMA
    ]


@pytest.mark.parametrize("name", ["location", "cost_center", "purchase_order"])
def test_nested_shapes(day0, name):
    output, manifest = day0
    (entry,) = [f for f in manifest["files"] if f["source"] == name]

    records = read_records(output / entry["file"], name)

    for record in records:
        for field in CONFIG[name].fields:
            assert_shape(record[field.name], field.type, field.name)


def test_day0_has_one_file_per_source(day0):
    """The stage 3 check compares each bronze table with this one file."""
    _, manifest = day0

    assert sorted(f["source"] for f in manifest["files"]) == sorted(CONFIG)
