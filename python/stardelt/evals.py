"""Run the catalog's evals (#125): ask, execute read-only, post the verdict."""

from stardelt import api, statements


class EvalRunError(RuntimeError):
    """The run could not be recorded; the message is one sentence for the person."""


def list_evals(nova, catalog):
    return nova.call("catalog_eval_list", query={"catalog": catalog})


def ask_and_run(nova, ev, catalog, endpoint=None, mode=None):
    """One eval: the answer body slice 2 expects, or an ``error`` body."""
    question = {"question": ev["question"]}
    if endpoint:
        question["endpoint"] = endpoint
    if mode:
        question["mode"] = mode
    answer = nova.call("ask_answer", body=question, query={"catalog": catalog})
    body = {"model": answer.get("model"), "endpoint": answer.get("endpoint")}
    if answer.get("mode"):
        body["mode"] = answer["mode"]
    sql = answer.get("sql")
    if not sql:
        body["error"] = (answer.get("sentence") or "Ask answered no SQL")[:2000]
        return body
    body["sql"] = sql
    try:
        result = statements.run(nova, sql)
    except (statements.StatementError, api.StardeltApiError) as e:
        body["error"] = str(e)[:2000]
        return body
    if result.truncated:
        body["error"] = "the answer was truncated"
        return body
    body["rows"] = [list(row) for row in result.rows]
    return body


def run(nova, catalog, only=None, endpoint=None, mode=None):
    """Every eval of the catalog: returns ``[(eval, run_row), …]``."""
    out = []
    for ev in list_evals(nova, catalog):
        if only is not None and ev["id"] != only:
            continue
        body = ask_and_run(nova, ev, catalog, endpoint=endpoint, mode=mode)
        out.append((ev, nova.call("eval_run_create", path={"id": ev["id"]}, body=body)))
    return out
