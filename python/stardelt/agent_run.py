"""``stardelt agent run``: start a propose-only autonomous Agent job and follow its events.

``POST /api/ask/jobs`` (``ask_jobs_create``) starts one durable job in Nova and answers
``AskRunSummary`` (``id``, ``state``, ``origin``, ``executor``, ...). With ``--wait`` the
command follows ``GET /api/ask/runs/{id}/events`` (``ask_run_events``) as server-sent events
and stops at the terminal ``answer`` or ``error`` event.

The job's goal, the server's step summaries and its answer are untrusted text: they are
written to stdout/stderr as plain text and never rendered, evaluated or passed to a shell.
"""

import json
import re
import sys
from urllib.parse import quote

JOB_ID = re.compile(r"[A-Za-z0-9-]+")


def parse_sse(lines):
    """Yield ``(event, data)`` for each blank-line-terminated SSE block.

    Multiple ``data:`` lines are joined with a newline and decoded with ``json.loads``. A
    block without an ``event:`` line or whose data is not JSON is skipped, as are comment
    lines (keep-alives start with ``:``) and blank keep-alives.
    """
    event = None
    data_lines = []
    for line in lines:
        line = line.rstrip("\r\n")
        if not line:
            if event is not None and data_lines:
                try:
                    data = json.loads("\n".join(data_lines))
                except ValueError:
                    pass
                else:
                    yield event, data
            event = None
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        name, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if name == "event":
            event = value
        elif name == "data":
            data_lines.append(value)


def run(nova, goal, *, endpoint=None, wait=False, out=None, err=None):
    """Start one autonomous Agent job; return ``0`` on success, ``1`` on an error.

    Without ``wait`` the job id is written to ``out`` and the command returns at once.
    With ``wait`` the events are followed until ``answer`` or ``error``.
    """
    out = sys.stdout if out is None else out
    err = sys.stderr if err is None else err
    body = {"goal": goal, "origin": "autonomous"}
    if endpoint:
        body["endpoint"] = endpoint
    job = nova.call("ask_jobs_create", body=body)
    job_id = job.get("id") if isinstance(job, dict) else None
    if not isinstance(job_id, str) or not JOB_ID.fullmatch(job_id):
        err.write("stardelt: Nova returned no job id\n")
        return 1
    if not wait:
        out.write(job_id + "\n")
        return 0
    response = nova._request("GET", f"/api/ask/runs/{quote(job_id, safe='')}/events", stream=True)
    try:
        for event, data in parse_sse(response.iter_lines(decode_unicode=True)):
            if not isinstance(data, dict):
                data = {}
            if event == "run":
                continue
            if event == "step":
                err.write(f"step: {data.get('summary', '')}\n")
            elif event == "budget":
                err.write("budget: " + json.dumps(data, sort_keys=True) + "\n")
            elif event == "pending":
                err.write(f"proposal pending: {data.get('id') or data.get('actionId') or ''}\n")
            elif event == "answer":
                out.write(str(data.get("answer") or data.get("text") or "") + "\n")
                pending_action = data.get("pendingAction")
                if isinstance(pending_action, dict) and pending_action.get("id"):
                    err.write(f"proposal pending: {pending_action['id']}\n")
                return 0
            elif event == "error":
                err.write(f"stardelt: {data.get('error') or 'the Agent job failed'}\n")
                return 1
    finally:
        response.close()
    err.write("stardelt: the Agent job stream ended before an answer\n")
    return 1
