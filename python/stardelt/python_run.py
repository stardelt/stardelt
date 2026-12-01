"""The one process a `python` task pod runs: fetch the published file, run it, cancel on stop.

A scheduled python task is user code, so its pod holds no storage credential. The DAG in the
Airflow worker, which does hold the object-store connection, signs one URL and hands it here:

    PYTHON_GET_URL       pre-signed GET of the pinned object version (the .py file to run)

The rest of the contract is the notebook task's, with the prefix PYTHON:

    PYTHON_PARAMS        JSON object of parameter values (strings only)
    PYTHON_RUN_DATE      YYYY-MM-DD of the run, passed as `run_date`
    PYTHON_RUN_ID        the run's id, passed as `run_id`
    TRINO_URL            the query engine (to cancel a statement on stop)
    PIPELINE_*           the pipeline principal's credentials (``stardelt._token()``)
    STARDELT_QUERY_IDS   file of statement ids to cancel (default /tmp/stardelt-query-ids)

Parameters reach the file twice: as ``PARAM_<NAME>`` environment variables (upper-case, with
every non-alphanumeric character replaced by ``_``) and through ``stardelt.params()``.
``run_date`` and ``run_id`` are reserved and win over a saved parameter of the same name.

Exit code 0 is success and the child's code is the task's code. Standard output and standard
error are the task log: the child inherits both, nothing is captured. There is no executed
copy to upload. A stop (SIGTERM) cancels every statement id the helper recorded and passes
SIGTERM to the child's process group, then SIGKILL after ``STOP_GRACE_SECONDS``; the wrapper
exits 143. A contract error exits 2. Nothing secret is logged.

SPDX-License-Identifier: MIT
"""
from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import time

import requests

from stardelt.notebook_run import (
    STOP_GRACE_SECONDS,
    _kill_group,
    _query_ids_path,
    _wait,
    cancel_recorded_queries,
)

log = logging.getLogger("stardelt.python_run")

PATH_IN = "/tmp/job.py"
DOWNLOAD_LIMIT = 10 * 1024 * 1024
PARAM_PREFIX = "PARAM_"


class ContractError(Exception):
    """The pod's environment does not hold a usable python-task contract."""


def _required(name):
    """The value of a required variable, or a one-line ``ContractError`` naming it."""
    value = os.environ.get(name, "").strip()
    if not value:
        raise ContractError(f"{name} is not set — the DAG must give this pod its python contract.")
    return value


def download(url, dest, limit=DOWNLOAD_LIMIT):
    """Stream the file behind the pre-signed GET into ``dest``; return its size in bytes."""
    if not url:
        raise ContractError("PYTHON_GET_URL is not set — the DAG must sign the file for this pod.")
    try:
        with requests.get(url, stream=True, timeout=30) as response:
            if response.status_code != 200:
                raise ContractError(f"the python file could not be fetched (HTTP {response.status_code})")
            declared = response.headers.get("Content-Length", "")
            if declared.isdigit() and int(declared) > limit:
                raise ContractError(f"the python file is bigger than the {limit}-byte limit")
            size = 0
            with open(dest, "wb") as out:
                for chunk in response.iter_content(64 * 1024):
                    size += len(chunk)
                    if size > limit:
                        raise ContractError(f"the python file is bigger than the {limit}-byte limit")
                    out.write(chunk)
    except requests.RequestException as exc:
        raise ContractError(f"the python file could not be fetched ({type(exc).__name__})") from None
    except ContractError:
        try:
            os.unlink(dest)
        except OSError:
            pass
        raise
    return size


def parameters():
    """``run_date``, ``run_id``, then ``PYTHON_PARAMS``; values stay strings."""
    merged = {"run_date": _required("PYTHON_RUN_DATE"), "run_id": _required("PYTHON_RUN_ID")}
    raw = os.environ.get("PYTHON_PARAMS", "").strip() or "{}"
    try:
        given = json.loads(raw)
    except ValueError:
        raise ContractError("PYTHON_PARAMS is not valid JSON") from None
    if not isinstance(given, dict):
        raise ContractError("PYTHON_PARAMS must be a JSON object of string values")
    for name, value in given.items():
        if not isinstance(value, str):
            raise ContractError(f"PYTHON_PARAMS value for {name!r} is not a string")
    for name, value in given.items():
        merged.setdefault(name, value)
    return merged


def environment(base, params):
    """``base`` plus one ``PARAM_<NAME>`` per parameter; the run values win over a saved one."""
    env = dict(base)
    for name, value in params.items():
        key = PARAM_PREFIX + "".join(char if char.isalnum() else "_" for char in name).upper()
        env.setdefault(key, value)
    return env


def build_command():
    """The child's argument list: ``python3 /tmp/job.py``."""
    return [os.environ.get("STARDELT_PYTHON", "").strip() or "python3", PATH_IN]


def main():
    """Run one python task; return the exit code the pod should carry."""
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(message)s")
    stopping = False
    child = None

    def on_sigterm(signum, frame):  # noqa: ARG001 - the signal handler signature
        nonlocal stopping
        if stopping:
            return
        stopping = True
        log.info("stop requested: cancelling the recorded statements")
        cancel_recorded_queries()
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    previous = signal.signal(signal.SIGTERM, on_sigterm)
    try:
        try:
            size = download(_required("PYTHON_GET_URL"), PATH_IN)
            log.info("downloaded the python file: %d bytes", size)
            if stopping:  # the pod is being deleted; there is no run to start
                log.info("stop requested during the download; not starting the python file")
                return 143
            params = parameters()
            log.info("running the python file: %d parameter(s)", len(params))
            env = environment(os.environ, params)
            # The helper only records ids when the file is named; the wrapper always needs them.
            env.setdefault("STARDELT_QUERY_IDS", _query_ids_path())
            child = subprocess.Popen(build_command(), start_new_session=True, env=env)
            rc = _wait(child, lambda: stopping)
        except ContractError as exc:
            log.error("%s", exc)
            return 2

        if stopping:
            return 143
        return rc
    finally:
        signal.signal(signal.SIGTERM, previous)
        if child is not None and child.poll() is None:
            _kill_group(child)
            child.wait()


if __name__ == "__main__":
    raise SystemExit(main())
