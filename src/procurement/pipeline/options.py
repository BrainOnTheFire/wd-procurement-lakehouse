"""Auto Loader settings of the bronze tables. Pure Python, so it can be unit-tested."""

from procurement.config import FILE_TIME_COLUMN, ConfigError, SourceConfig

RESCUED_DATA_COLUMN = "_rescued_data"

# `_metadata` is a hidden column of file sources: `*` does not include it.
METADATA_COLUMNS = (
    "_metadata.file_path AS _source_file",
    f"_metadata.file_modification_time AS {FILE_TIME_COLUMN}",
    "current_timestamp() AS _ingested_at",
)

# Set here for every source, or managed by the pipeline; sources.yml must not set them.
RESERVED_OPTIONS = (
    "cloudFiles.format",
    "cloudFiles.schemaEvolutionMode",
    "cloudFiles.schemaLocation",
    "rescuedDataColumn",
)


def _option_text(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def auto_loader_options(source: SourceConfig) -> dict[str, str]:
    """Options of `spark.readStream.format("cloudFiles")`; the schema is passed separately."""
    reserved = [name for name in source.reader_options if name in RESERVED_OPTIONS]
    if reserved:
        raise ConfigError(f"source {source.name!r}: reader_options must not set {reserved}")
    return {
        "cloudFiles.format": source.format,
        # The schema is fixed. Whatever does not match it goes to the rescued data column,
        # which has to be named explicitly when a schema is given.
        "cloudFiles.schemaEvolutionMode": "none",
        "rescuedDataColumn": RESCUED_DATA_COLUMN,
        **{name: _option_text(value) for name, value in source.reader_options.items()},
    }


def landing_directory(landing_path: str, source: SourceConfig) -> str:
    return f"{landing_path.rstrip('/')}/{source.name}/"


def bronze_table_name(source: SourceConfig) -> str:
    return f"bronze_{source.name}"
