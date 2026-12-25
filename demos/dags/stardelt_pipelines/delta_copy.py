"""Run a `delta-copy` task as a pod of its own (`ghcr.io/stardelt/delta-copy:demo`, the tool image).

The pod shape lives in `delta_tool.py`; this module binds it to the copy binary and image.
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

IMAGE_ENV = "PIPELINE_DELTA_COPY_IMAGE"
DEFAULT_IMAGE = "ghcr.io/stardelt/delta-copy:demo"
BINARY = "/usr/local/bin/stardelt-delta-copy"


def copy_arguments(source: str, target: str, target_location: str) -> list[str]:
    """The tool's arguments for one copy: a list, never a shell string."""
    return tool_arguments(BINARY, source, target, target_location)


class DeltaCopyPodOperator(DeltaToolPodOperator):
    """One `delta-copy` task, run in a pod of the pinned tool image."""

    image_env = IMAGE_ENV
    default_image = DEFAULT_IMAGE
    binary = BINARY
    label_name = "pipeline-delta-copy"
