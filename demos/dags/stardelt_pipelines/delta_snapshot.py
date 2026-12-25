"""Run a `delta-snapshot` task as a pod of its own (`demos/images/delta-snapshot`, the tool image).

The pod shape lives in `delta_tool.py`; this module binds it to the snapshot binary and image.
"""
from __future__ import annotations

from stardelt_pipelines.delta_tool import (
    CATALOG_TOKEN_AUDIENCE,
    CATALOG_TOKEN_DIR,
    CATALOG_URI_ENV,
    DEFAULT_CATALOG_URI,
    RUNNER,
    S3_SECRET,
    DeltaToolPodOperator,
    KubernetesPodOperator,
    pod_env,
    tool_arguments,
)

IMAGE_ENV = "PIPELINE_DELTA_SNAPSHOT_IMAGE"
DEFAULT_IMAGE = "ghcr.io/stardelt/delta-snapshot:demo"
BINARY = "/usr/local/bin/stardelt-delta-snapshot"


def snapshot_arguments(source: str, target: str, target_location: str) -> list[str]:
    """The tool's arguments for one snapshot: a list, never a shell string."""
    return tool_arguments(BINARY, source, target, target_location)


class DeltaSnapshotPodOperator(DeltaToolPodOperator):
    """One `delta-snapshot` task, run in a pod of the pinned tool image."""

    image_env = IMAGE_ENV
    default_image = DEFAULT_IMAGE
    binary = BINARY
    label_name = "pipeline-delta-snapshot"
