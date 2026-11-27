import json
from pathlib import Path

import pytest

from procurement.generator.run import MANIFEST_DIR, MANIFEST_NAME, generate, run_id

SEED = 42
DAYS = (0, 1, 2, 3)


@pytest.fixture(scope="session")
def landing(tmp_path_factory) -> Path:
    """Small-scale day0 and three deltas written into one folder. Treat as read-only."""
    output = tmp_path_factory.mktemp("landing")
    for day in DAYS:
        generate(output, "small", SEED, day)
    return output


@pytest.fixture(scope="session")
def manifests(landing) -> dict[int, dict]:
    return {
        day: json.loads(
            (landing / MANIFEST_DIR / run_id(day) / MANIFEST_NAME).read_text(encoding="utf-8")
        )
        for day in DAYS
    }
