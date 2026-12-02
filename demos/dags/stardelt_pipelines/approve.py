"""The branch an approval publishes (stardelt/stardelt#123 slice 2b-ii).

An approval is a DAG run of `<dag_id>__approve` whose conf names the branch:
`{"approve": {"branch": "audit_0123456789abcdef"}}`. It is the only input: the branch is
never taken from a run id, because the approval runs in its own DAG run days later.
"""

APPROVE_SUFFIX = "__approve"
REJECT_SUFFIX = "__reject"


def reject_conf(conf: dict | None) -> tuple[str, str] | None:
    """The branch and reason a reject run drops; `None` for every other run."""
    if not isinstance(conf, dict):
        return None
    reject = conf.get("reject")
    if reject is None:
        return None
    if not isinstance(reject, dict):
        raise ValueError('a reject run sends {"reject": {"branch": "<branch>", "reason": "<text>"}}')
    branch = reject.get("branch")
    reason = reject.get("reason")
    if not isinstance(branch, str) or not branch:
        raise ValueError('a reject run names its branch: {"reject": {"branch": "<branch>", ...}}')
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("a reject run carries a reason")
    return branch, reason.strip()


def approve_branch(conf: dict | None) -> str | None:
    """The branch an approve run publishes; `None` for every other run."""
    if not isinstance(conf, dict):
        return None
    approve = conf.get("approve")
    if approve is None:
        return None
    if not isinstance(approve, dict):
        raise ValueError('an approve run sends {"approve": {"branch": "<branch>"}}')
    branch = approve.get("branch")
    if not isinstance(branch, str) or not branch:
        raise ValueError('an approve run names its branch: {"approve": {"branch": "<branch>"}}')
    return branch
