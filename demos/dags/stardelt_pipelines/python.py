"""Run a `python` task as a pod of its own (stardelt/stardelt#14).

A `python` task is the notebook pod with three differences: the published file is a `.py`
file, its process is ``python3 -m stardelt.python_run``, and nothing is uploaded afterwards.
Everything else — the image, the principal's Secret, the catalog token, the connection and
the CA mount — comes from `NotebookPodOperator`.
"""
from __future__ import annotations

from stardelt_pipelines.notebook import NotebookPodOperator


class PythonPodOperator(NotebookPodOperator):
    """One `python` task, run in a pod of the pinned notebook image."""

    KIND = "python"
    COMMAND_MODULE = "stardelt.python_run"
    ENV_PREFIX = "PYTHON"

    def __init__(self, *, python_file: str, **kwargs) -> None:
        super().__init__(notebook=python_file, executed_copy=False, **kwargs)
