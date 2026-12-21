"""``stardelt agent serve``: the harness behind an HTTP door, for the managed agent pod.

The terminal REPL (``stardelt agent``) is for a person at a keyboard. The managed pod
(stardelt/stardelt#2384) needs the same loop behind an HTTP door so Nova can hand it a
question and stream the steps back:

- ``GET /healthz`` answers ``{"status": "ok", "endpoint": "<name>"}``;
- ``POST /v1/ask`` takes ``{"messages": [{"role": "user", "content": "..."}]}`` (plus
  ``mode``: ``"ask"`` by default, or ``"agent"``) and answers
  ``text/event-stream``: one ``step`` event (``{"text": "..."}``) per tool call as it returns,
  then — in Agent mode only — one ``proposal`` event with the plan (``{"steps": [...],
  "reason": "..."}``), then one ``answer`` event (``{"text": "..."}``), or one ``error`` event
  (``{"error": "...", "status": <code>}``) in place of the answer;
- ``POST /v1/jobs`` runs one durable Agent job (#3729 slice 3): it takes
  ``{"jobId": "<id>", "messages": [...], "mode": "agent"}`` and answers
  ``text/event-stream`` with ``step``, ``budget``, ``answer`` and ``error`` events. The job
  never emits ``proposal``: its ``propose_actions`` tool posts the plan to Nova
  (``agent_job_propose``) and polls ``agent_job_proposal`` until the person decides.

One question, ask or job, runs at a time on the pod: while another is running the door
answers ``429`` before any stream header.

The pod holds no person's token: its Nova client reads the projected ``nova-agent`` token
from ``STARDELT_TOKEN_FILE`` on every request (``stardelt.cli``), and Nova maps the pod to
its person. The server binds loopback by default; the operator passes ``--bind 0.0.0.0``
inside the pod, where the NetworkPolicy is the door. The pod's door withholds rows unless
its endpoint allows them.

Inside a managed pod the operator mounts a per-pod credential as ``STARDELT_DOOR_TOKEN``:
Nova sends it as ``Authorization: Bearer …`` and the door refuses ``/v1/ask`` and
``/v1/jobs`` to a caller that does not present it. ``/healthz`` stays open (the readiness
probe); a local ``stardelt agent serve`` without the variable keeps serving as before.
"""

import hmac
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from stardelt import agent, mcp

MAX_BODY = 1 << 20  # 1 MiB: a thread of questions, not a file.

# One question at a time: the pod has one in-process MCP server and one person.
ASK_LOCK = threading.Lock()


def server(nova, endpoint, *, bind="127.0.0.1", port=8080, max_steps=None, send_rows=False, log=lambda line: None):
    """The HTTP server, not yet serving: the caller starts ``serve_forever`` (tests use port 0)."""
    token = os.environ.get("STARDELT_DOOR_TOKEN", "").strip()
    config = agent.load_config(nova)
    handler = _handler(nova, mcp.Server(nova), endpoint, max_steps, send_rows, log, token=token, config=config)
    httpd = ThreadingHTTPServer((bind, port), handler)
    httpd.daemon_threads = True
    return httpd


def serve(nova, endpoint, *, bind="127.0.0.1", port=8080, max_steps=None, send_rows=False, log=None):
    """Answer questions until the process is stopped (SIGTERM from the pod's stop)."""
    log = log or (lambda line: sys.stderr.write(line + "\n"))
    httpd = server(nova, endpoint, bind=bind, port=port, max_steps=max_steps, send_rows=send_rows, log=log)
    if not os.environ.get("STARDELT_DOOR_TOKEN", "").strip():
        log("stardelt-agent: the door is open (no STARDELT_DOOR_TOKEN)")
    log(f"stardelt-agent: listening on {bind}:{httpd.server_address[1]}, endpoint {endpoint}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


def _handler(nova, tools, endpoint, max_steps, send_rows, log, token="", config=None):
    class Handler(BaseHTTPRequestHandler):
        # The answer is a stream that ends with the connection; HTTP/1.0 says that without
        # chunking it by hand.
        protocol_version = "HTTP/1.0"

        def log_message(self, format, *args):
            log("stardelt-agent: " + format % args)

        def do_GET(self):
            if self.path == "/healthz":
                self._json(200, {"status": "ok", "endpoint": endpoint})
            else:
                self._json(404, {"error": f"no route {self.path}"})

        def do_POST(self):
            if self.path not in ("/v1/ask", "/v1/jobs"):
                self._json(404, {"error": f"no route {self.path}"})
                return
            body = self._body()
            if body is None:
                return
            job_id = None
            if self.path == "/v1/jobs":
                job_id = body.get("jobId") if isinstance(body, dict) else None
                messages = body.get("messages") if isinstance(body, dict) else None
                mode = body.get("mode") if isinstance(body, dict) else None
                if not isinstance(job_id, str) or not job_id.strip():
                    self._json(400, {"error": "jobId must be a non-empty string"})
                    return
                if mode != "agent":
                    self._json(400, {"error": "mode is agent for a job"})
                    return
                problem = _check(messages, mode)
            else:
                messages = body.get("messages") if isinstance(body, dict) else None
                mode = body.get("mode", "ask") if isinstance(body, dict) else "ask"
                problem = _check(messages, mode)
            if problem:
                self._json(400, {"error": problem})
                return
            if token:
                sent = self.headers.get("Authorization", "").encode()
                if not hmac.compare_digest(sent, f"Bearer {token}".encode()):
                    self._json(401, {"error": "the door needs the credential Nova sends"})
                    return
            if not ASK_LOCK.acquire(blocking=False):
                self._json(429, {"error": "another question is running on this pod; try again when it finishes"})
                return
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Connection", "close")
                self.end_headers()
                try:
                    if self.path == "/v1/jobs":
                        text = agent.run_job(
                            nova,
                            tools,
                            endpoint,
                            messages,
                            job_id=job_id,
                            config=config,
                            say=lambda line: self._event("step", {"text": line}),
                            on_budget=lambda budget: self._event("budget", budget),
                            send_rows=send_rows,
                        )
                    else:
                        text = agent.ask(
                            nova,
                            tools,
                            endpoint,
                            messages,
                            max_steps=max_steps,
                            send_rows=send_rows,
                            config=config,
                            say=lambda line: self._event("step", {"text": line}),
                            propose=(
                                (lambda plan: self._event("proposal", plan))
                                if mode == "agent"
                                else None
                            ),
                        )
                except Exception as error:  # the door answers a sentence, never a traceback
                    self._event("error", {"error": _sentence(error), "status": _status(error)})
                else:
                    self._event("answer", {"text": text})
            finally:
                ASK_LOCK.release()

        def _body(self):
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._json(400, {"error": "Content-Length is not a number"})
                return None
            if length > MAX_BODY:
                self._json(413, {"error": f"the body is larger than {MAX_BODY} bytes"})
                return None
            raw = self.rfile.read(length) if length else b""
            try:
                return json.loads(raw or b"null")
            except ValueError:
                self._json(400, {"error": "the body is not JSON"})
                return None

        def _event(self, name, payload):
            data = json.dumps(payload, ensure_ascii=False)
            self.wfile.write(f"event: {name}\ndata: {data}\n\n".encode())
            self.wfile.flush()

        def _json(self, status, payload):
            data = json.dumps(payload, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return Handler


def _check(messages, mode="ask"):
    """None for a well-shaped thread, else the sentence the door answers with."""
    if mode not in ("ask", "agent"):
        return "mode is ask or agent"
    if not isinstance(messages, list) or not messages:
        return "messages must be a non-empty list"
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            return f"messages[{index}] is not an object"
        if not isinstance(message.get("role"), str) or not message["role"]:
            return f"messages[{index}].role is missing"
        if not isinstance(message.get("content"), str):
            return f"messages[{index}].content is missing"
    return None


def _sentence(error):
    message = getattr(error, "message", None) or str(error) or "the agent did not answer"
    return " ".join(str(message).split())


def _status(error):
    status = getattr(error, "status", None)
    return status if isinstance(status, int) else 500
