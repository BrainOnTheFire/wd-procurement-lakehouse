"""The row that says which package code a pipeline update ran. Plain Python, so it can be tested."""

from procurement.build_info import BuildInfo

TABLE_NAME = "pipeline_package"


def _text(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def record_query(info: BuildInfo, package_version: str) -> str:
    """One row. `recorded_at` shows which update wrote it, and it changes on every refresh."""
    git_dirty = "NULL" if info.git_dirty is None else str(info.git_dirty).upper()
    return (
        "SELECT\n"
        f"  {_text(info.content_hash)} AS content_hash,\n"
        f"  {_text(info.git_sha)} AS git_sha,\n"
        f"  CAST({git_dirty} AS BOOLEAN) AS git_dirty,\n"
        f"  {_text(info.built_at)} AS built_at,\n"
        f"  {_text(package_version)} AS package_version,\n"
        "  current_timestamp() AS recorded_at"
    )
