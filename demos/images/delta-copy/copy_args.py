"""Pure argument validation for the delta-copy tool image."""

import re

S3_LOCATION = re.compile(r"^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/[^\s\x00-\x1f'\";]{1,440}$")
MAX_LOCATION = 512
IDENTIFIER = re.compile(r"^[A-Za-z0-9_-]+$")


def parse_target(text) -> tuple[str, str, str]:
    """Parse `<catalog>.<namespace>.<table>` into its three parts."""
    message = "the target must be <catalog>.<namespace>.<table>"
    if not isinstance(text, str):
        raise ValueError(message)
    parts = text.split(".")
    if len(parts) != 3 or any(not part for part in parts):
        raise ValueError(message)
    for part in parts:
        if not IDENTIFIER.fullmatch(part):
            raise ValueError("target names may only be letters, digits, underscore or dash")
    return parts[0], parts[1], parts[2]


def parse_location(text) -> str:
    """Validate an `s3://<bucket>/<prefix>` location and strip one trailing `/`."""
    message = "the location must be an s3://<bucket>/<prefix> URI"
    if not isinstance(text, str):
        raise ValueError(message)
    if text.endswith("/"):
        text = text[:-1]
    if len(text) > MAX_LOCATION or not S3_LOCATION.fullmatch(text):
        raise ValueError(message)
    return text


def quoted_target(target: tuple[str, str, str]) -> str:
    """Backtick-quote each part; safe because parse_target allows only `[A-Za-z0-9_-]`."""
    return ".".join(f"`{part}`" for part in target)


def row_count_refusal(source_rows: int, copied_rows: int) -> str | None:
    """Return the refusal sentence when the counts differ, else None."""
    if source_rows == copied_rows:
        return None
    return f"row count mismatch: source={source_rows} copied={copied_rows}"
