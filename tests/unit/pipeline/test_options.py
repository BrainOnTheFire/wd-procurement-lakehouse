from dataclasses import replace
from pathlib import Path

import pytest

from procurement.config import ConfigError, load_sources
from procurement.pipeline.options import RESERVED_OPTIONS, auto_loader_options, landing_directory

CONFIG = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")

CSV = {"header": "true", "escape": '"'}
EXPECTED_FORMAT_OPTIONS = {
    "currency": ("csv", CSV),
    "payment_terms": ("csv", CSV),
    "exchange_rate": ("csv", CSV),
    "location": ("json", {"multiLine": "true"}),
    "spend_category": ("csv", CSV),
    "supplier": ("csv", CSV),
    "cost_center": ("json", {"multiLine": "true"}),
    "purchase_order": ("json", {}),
    "supplier_invoice": ("xml", {"rowTag": "Invoice"}),
    "invoice_payment": ("parquet", {}),
}


@pytest.mark.parametrize("name", EXPECTED_FORMAT_OPTIONS)
def test_exact_options_per_source(name):
    file_format, format_options = EXPECTED_FORMAT_OPTIONS[name]

    assert auto_loader_options(CONFIG[name]) == {
        "cloudFiles.format": file_format,
        "cloudFiles.schemaEvolutionMode": "none",
        "rescuedDataColumn": "_rescued_data",
        **format_options,
    }


@pytest.mark.parametrize("option", RESERVED_OPTIONS)
def test_sources_cannot_override_shared_options(option):
    source = replace(CONFIG["supplier"], reader_options={option: "x"})

    with pytest.raises(ConfigError, match="must not set"):
        auto_loader_options(source)


@pytest.mark.parametrize("root", ["/Volumes/c/ops/landing", "/Volumes/c/ops/landing/"])
def test_landing_directory(root):
    assert landing_directory(root, CONFIG["supplier"]) == "/Volumes/c/ops/landing/supplier/"
