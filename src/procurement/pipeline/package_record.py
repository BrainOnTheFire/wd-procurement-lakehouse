"""The row that says which package code a pipeline update ran. Plain Python, so it can be tested."""

from procurement.build_info import BuildInfo
from procurement.rules import sql_string

TABLE_NAME = "pipeline_package"


def record_query(info: BuildInfo, package_version: str) -> str:
    """One row. `recorded_at` shows which update wrote it, and it changes on every refresh."""
    git_dirty = "NULL" if info.git_dirty is None else str(info.git_dirty).upper()
    return (
        "SELECT\n"
        f"  {sql_string(info.content_hash)} AS content_hash,\n"
        f"  {sql_string(info.git_sha)} AS git_sha,\n"
        f"  CAST({git_dirty} AS BOOLEAN) AS git_dirty,\n"
        f"  {sql_string(info.built_at)} AS built_at,\n"
        f"  {sql_string(package_version)} AS package_version,\n"
        "  current_timestamp() AS recorded_at"
    )
