"""The two SQL helpers that setup.py and tags.py share. Other modules import them from setup."""

from collections.abc import Callable
from typing import Any

# `spark.sql` or a stand-in: runs one statement and returns something with `collect()`.
Sql = Callable[[str], Any]


def quoted(*parts: str) -> str:
    return ".".join(f"`{part}`" for part in parts)
