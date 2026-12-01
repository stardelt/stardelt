"""Tests for the python task wrapper (``python/stardelt/python_run.py``).

No cluster and no object store needed: one ``http.server`` fake stands in for the pre-signed
GET, another for Trino's cancel endpoint, and a small script stands in for the published .py
file. What these cannot prove — a real pre-signed URL, a real SIGTERM from a deleted pod — the
pod slice of stardelt/stardelt#14 covers.

SPDX-License-Identifier: MIT
"""

import base64
import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from stardelt import python_run


def _jwt(seconds=3600):
    """A token shaped like the pod's: not expired, so ``stardelt._token()`` returns it as-is."""
    payload = base64.urlsafe_b64encode(
        json.dumps({"preferred_username": "pipeline-runner", "exp": time.time() + seconds}).encode()
    ).decode().rstrip("=")
    return f"header.{payload}.sig"


FAKE_TASK = '''#!/usr/bin/env python3
"""Stands in for the published .py file: records a statement id, then exits."""
import os
import sys
import time

ids = os.environ.get("STARDELT_QUERY_IDS")
if ids:
    with open(ids, "w", encoding="utf-8") as handle:
        handle.write("query-1\\n")
marker = os.environ.get("FAKE_TASK_MARKER")
if marker:
    with open(marker, "w", encoding="utf-8") as handle:
        handle.write("started")
delay = float(os.environ.get("FAKE_TASK_SLEEP", "0"))
if delay:
    time.sleep(delay)
sys.exit(int(os.environ.get("FAKE_TASK_RC", "0")))
'''


class FakeStore:
    """The object store behind one pre-signed GET: serves ``body``."""

    def __init__(self, body=b"", status=200, send_content_length=True):
        self.body = body
        self.status = status
        self.send_content_length = send_content_length
        self.paths = []
        store = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # a test server must not write to stderr
                pass

            def do_GET(self):
                store.paths.append(("GET", self.path))
                self.send_response(store.status)
                if store.send_content_length:
                    self.send_header("Content-Length", str(len(store.body)))
                else:
                    self.close_connection = True  # body is delimited by the close
                self.end_headers()
                self.wfile.write(store.body)

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class FakeTrino:
    """Just the cancel endpoint: records each ``DELETE /v1/query/<id>`` and answers 204."""

    def __init__(self):
        self.deletes = []
        self.authorizations = []
        trino = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_DELETE(self):
                trino.deletes.append(self.path)
                trino.authorizations.append(self.headers.get("Authorization"))
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class FakeResponse:
    """The subset of ``requests.Response`` that ``download`` uses."""

    def __init__(self, status, chunks=(), declared=None):
        self.status_code = status
        self.headers = {} if declared is None else {"Content-Length": str(declared)}
        self._chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, size):
        yield from self._chunks


@pytest.fixture
def store():
    fake = FakeStore(body=FAKE_TASK.encode())
    try:
        yield fake
    finally:
        fake.close()


@pytest.fixture
def trino():
    fake = FakeTrino()
    try:
        yield fake
    finally:
        fake.close()


@pytest.fixture
def task(tmp_path, monkeypatch, store):
    """A pod with the contract of the ticket; the published file comes from the fake store."""
    monkeypatch.setattr(python_run, "PATH_IN", str(tmp_path / "job.py"))
    monkeypatch.setenv("PYTHON_GET_URL", f"{store.url}/job.py?X-Amz-Signature=url-canary")
    monkeypatch.setenv("PYTHON_RUN_DATE", "2026-12-01")
    monkeypatch.setenv("PYTHON_RUN_ID", "run-1")
    monkeypatch.setenv("TRINO_TOKEN", _jwt())
    for name in (
        "PYTHON_PARAMS",
        "STARDELT_QUERY_IDS",
        "STARDELT_PYTHON",
        "TRINO_URL",
        "PIPELINE_CLIENT_SECRET",
        "PIPELINE_TOKEN_URL",
        "FAKE_TASK_RC",
        "FAKE_TASK_SLEEP",
        "FAKE_TASK_MARKER",
    ):
        monkeypatch.delenv(name, raising=False)
    return tmp_path


# parameters ----------------------------------------------------------------


def test_parameters_merge_run_values_first(monkeypatch):
    monkeypatch.setenv("PYTHON_RUN_DATE", "2026-12-01")
    monkeypatch.setenv("PYTHON_RUN_ID", "r1")
    monkeypatch.setenv("PYTHON_PARAMS", json.dumps({"run_date": "1999-01-01", "limit": "5"}))
    params = python_run.parameters()
    # run values first in the dict, and a saved parameter cannot date the run differently
    assert list(params) == ["run_date", "run_id", "limit"]
    assert params == {"run_date": "2026-12-01", "run_id": "r1", "limit": "5"}


def test_bad_params_exit_2(task, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="stardelt.python_run")
    monkeypatch.setenv("PYTHON_PARAMS", "[]")
    assert python_run.main() == 2
    problem = [r.getMessage() for r in caplog.records if "PYTHON_PARAMS" in r.getMessage()]
    assert len(problem) == 1
    assert "\n" not in problem[0]

    monkeypatch.setenv("PYTHON_PARAMS", "{not json")
    assert python_run.main() == 2


# download ------------------------------------------------------------------


def test_download_refuses_non_200_and_oversize(tmp_path, monkeypatch):
    dest = tmp_path / "job.py"
    monkeypatch.setattr(python_run.requests, "get", lambda *a, **k: FakeResponse(404))
    with pytest.raises(python_run.ContractError) as exc:
        python_run.download("https://objects.example/job.py?secret=url-canary", str(dest))
    assert str(exc.value) == "the python file could not be fetched (HTTP 404)"
    assert "url-canary" not in str(exc.value)
    assert "objects.example" not in str(exc.value)
    assert not dest.exists()  # no half-written file is left behind

    # No Content-Length: the limit has to hold while the body streams.
    monkeypatch.setattr(
        python_run.requests, "get", lambda *a, **k: FakeResponse(200, [b"x" * 2048])
    )
    with pytest.raises(python_run.ContractError) as exc:
        python_run.download("https://objects.example/job.py", str(dest), limit=1024)
    assert "bigger than the 1024-byte limit" in str(exc.value)
    assert not dest.exists()

    # A declared length above the limit is refused before the body is written.
    monkeypatch.setattr(
        python_run.requests, "get", lambda *a, **k: FakeResponse(200, [b"x"], declared=2048)
    )
    with pytest.raises(python_run.ContractError) as exc:
        python_run.download("https://objects.example/job.py", str(dest), limit=1024)
    assert "bigger than the 1024-byte limit" in str(exc.value)
    assert not dest.exists()


# the child's environment ---------------------------------------------------


def test_environment_prefixes_every_parameter():
    env = python_run.environment({"PATH": "/bin"}, {"limit": "5", "run-date": "x"})
    assert env["PATH"] == "/bin"
    assert env["PARAM_LIMIT"] == "5"
    assert env["PARAM_RUN_DATE"] == "x"
    assert "limit" not in env
    assert "run-date" not in env


# the child's exit code -----------------------------------------------------


def test_exit_code_is_propagated(task, monkeypatch):
    class FakeChild:
        pid = 4321

        def __init__(self, *args, **kwargs):
            pass

        def poll(self):
            return 7

        def wait(self, timeout=None):
            return 7

    monkeypatch.setattr(python_run.subprocess, "Popen", FakeChild)
    assert python_run.main() == 7


# stop ----------------------------------------------------------------------


def test_sigterm_cancels_recorded_queries_and_exits_143(task, trino, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="stardelt.python_run")
    caplog.set_level(logging.INFO, logger="stardelt.notebook_run")  # cancel_recorded_queries logs here
    monkeypatch.setenv("TRINO_URL", trino.url)
    ids = task / "statement-ids"
    monkeypatch.setenv("STARDELT_QUERY_IDS", str(ids))
    marker = task / "started"
    monkeypatch.setenv("FAKE_TASK_MARKER", str(marker))
    monkeypatch.setenv("FAKE_TASK_SLEEP", "60")

    def stop_once_running():
        deadline = time.monotonic() + 20
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        os.kill(os.getpid(), signal.SIGTERM)  # what `kubectl delete pod` delivers

    killer = threading.Thread(target=stop_once_running, daemon=True)
    killer.start()
    rc = python_run.main()
    killer.join(timeout=5)

    assert rc == 143
    assert ids.read_text(encoding="utf-8").split() == ["query-1"]
    assert trino.deletes == ["/v1/query/query-1"]
    assert all(auth.startswith("Bearer ") for auth in trino.authorizations)
    assert "cancelled 1 of 1" in caplog.text


# what must never be logged -------------------------------------------------


def test_no_url_token_or_param_value_in_logs(task, store, monkeypatch, caplog, capsys):
    caplog.set_level(logging.INFO, logger="stardelt.python_run")
    monkeypatch.setenv("TRINO_TOKEN", "token-canary-0123456789")
    monkeypatch.setenv("PYTHON_PARAMS", json.dumps({"api_key": "hunter2"}))
    monkeypatch.setenv(
        "PYTHON_GET_URL",
        f"{store.url}/job.py?X-Amz-Signature=url-canary-0123456789&secret=secret-canary",
    )

    assert python_run.main() == 0

    captured = capsys.readouterr()
    seen = caplog.text + captured.out + captured.err
    for canary in ("url-canary", "secret-canary", "token-canary", "hunter2"):
        assert canary not in seen, f"{canary} reached the logs"
