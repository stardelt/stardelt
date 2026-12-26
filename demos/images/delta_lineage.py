"""Shared helper for recording a converted table's Delta source location."""

MIGRATED_FROM = "stardelt.migrated-from"


def sql_string_literal(value: str) -> str:
    """Return a Spark SQL single-quoted literal for any string."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
