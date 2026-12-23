"""Pure Delta protocol pre-check for the delta-snapshot tool image."""

import json

SNAPSHOT_PROTOCOL = (1, 2)
REFUSAL = (
    "InvalidProtocolVersionException: Delta protocol version ({reader},{writer}) "
    "is too new for this version of Delta Standalone Reader/Writer (1,2)"
)


def protocol_refusal(lines: list[str]) -> str | None:
    """Return the refusal sentence for a Delta log above protocol (1, 2), else None."""
    protocol = None
    for line in lines:
        try:
            action = json.loads(line)
        except json.JSONDecodeError:
            raise ValueError("Delta log line is not JSON") from None
        if isinstance(action, dict) and "protocol" in action:
            protocol = action["protocol"]
    if protocol is None:
        raise ValueError("the Delta log has no protocol action")
    if not isinstance(protocol, dict):
        raise ValueError("the Delta protocol version is not two integers")
    reader = protocol.get("minReaderVersion")
    writer = protocol.get("minWriterVersion")
    if (
        not isinstance(reader, int)
        or isinstance(reader, bool)
        or not isinstance(writer, int)
        or isinstance(writer, bool)
    ):
        raise ValueError("the Delta protocol version is not two integers")
    if (reader, writer) <= SNAPSHOT_PROTOCOL:
        return None
    return REFUSAL.format(reader=reader, writer=writer)


def parse_target(text: str) -> tuple[str, str, str]:
    """Parse `<catalog>.<namespace>.<table>` into its three parts."""
    parts = text.split(".")
    if len(parts) != 3 or any(not part for part in parts):
        raise ValueError("the target must be <catalog>.<namespace>.<table>")
    return parts[0], parts[1], parts[2]


def namespace_and_table(target: tuple[str, str, str]) -> tuple[str, str]:
    """Return the Iceberg (namespace, table) pair; the catalog is not part of it."""
    return target[1], target[2]
