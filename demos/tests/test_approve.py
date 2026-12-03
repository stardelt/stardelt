"""The branch an approval publishes (#123 slice 2b-ii)."""

import pytest

from stardelt_pipelines.approve import (
    APPROVE_SUFFIX,
    REJECT_SUFFIX,
    approve_branch,
    decision_dag_suffixes,
    reject_conf,
)


def test_a_normal_run_has_no_approval():
    assert approve_branch(None) is None
    assert approve_branch({}) is None
    assert approve_branch({"date": "2026-12-02"}) is None


def test_an_approval_names_its_branch():
    assert approve_branch({"approve": {"branch": "audit_0123456789abcdef"}}) == "audit_0123456789abcdef"


@pytest.mark.parametrize(
    "conf",
    [
        {"approve": True},
        {"approve": {}},
        {"approve": {"branch": ""}},
        {"approve": {"branch": "audit_x"}},
        {"approve": {"branch": "audit_0123456789ABCDEF"}},
        {"approve": {"branch": "audit_0123456789abcde"}},
        {"approve": {"branch": "audit_0123456789abcdef0"}},
        {"approve": {"branch": "other_0123456789abcdef"}},
        {"approve": {"branch": "audit_0123456789abcdeg"}},
    ],
)
def test_a_malformed_approval_is_refused(conf):
    with pytest.raises(ValueError):
        approve_branch(conf)


@pytest.mark.parametrize(
    ("publish", "suffixes"),
    [("proposal", (APPROVE_SUFFIX, REJECT_SUFFIX)), ("wap", ()), ("direct", ())],
)
def test_only_a_proposal_registers_decision_dags(publish, suffixes):
    assert decision_dag_suffixes(publish) == suffixes


def test_a_normal_run_has_no_rejection():
    assert reject_conf(None) is None
    assert reject_conf({}) is None
    assert reject_conf({"date": "2026-12-02"}) is None


def test_a_rejection_names_its_branch_and_reason():
    assert reject_conf(
        {"reject": {"branch": "audit_0123456789abcdef", "reason": "  prices are wrong  "}}
    ) == ("audit_0123456789abcdef", "prices are wrong")


@pytest.mark.parametrize(
    "conf",
    [
        {"reject": True},
        {"reject": {}},
        {"reject": {"branch": ""}},
        {"reject": {"branch": "audit_x", "reason": "  "}},
        {"reject": {"branch": "audit_x", "reason": "prices are wrong"}},
        {"reject": {"branch": "audit_0123456789ABCDEF", "reason": "prices are wrong"}},
        {"reject": {"branch": "audit_0123456789abcde", "reason": "prices are wrong"}},
        {"reject": {"branch": "audit_0123456789abcdef0", "reason": "prices are wrong"}},
        {"reject": {"branch": "other_0123456789abcdef", "reason": "prices are wrong"}},
        {"reject": {"branch": "audit_0123456789abcdeg", "reason": "prices are wrong"}},
    ],
)
def test_a_malformed_rejection_is_refused(conf):
    with pytest.raises(ValueError):
        reject_conf(conf)
