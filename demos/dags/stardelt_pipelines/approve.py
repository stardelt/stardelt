"""The branch an approval publishes (stardelt/stardelt#123 slice 2b-ii).

An approval is a DAG run of `<dag_id>__approve` whose conf names the branch:
`{"approve": {"branch": "audit_0123456789abcdef"}}`. It is the only input: the branch is
never taken from a run id, because the approval runs in its own DAG run days later.
"""

APPROVE_SUFFIX = "__approve"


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
