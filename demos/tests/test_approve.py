"""The branch an approval publishes (#123 slice 2b-ii)."""
from pathlib import Path

import pytest

from stardelt_pipelines.approve import APPROVE_SUFFIX, REJECT_SUFFIX, approve_branch, reject_conf

LOADER = Path(__file__).resolve().parents[1] / "dags" / "pipeline_loader.py"


def test_a_normal_run_has_no_approval():
    assert approve_branch(None) is None
    assert approve_branch({}) is None
    assert approve_branch({"date": "2026-12-02"}) is None


def test_an_approval_names_its_branch():
    assert approve_branch({"approve": {"branch": "audit_0123456789abcdef"}}) == "audit_0123456789abcdef"


@pytest.mark.parametrize("conf", [{"approve": True}, {"approve": {}}, {"approve": {"branch": ""}}])
def test_a_malformed_approval_is_refused(conf):
    with pytest.raises(ValueError):
        approve_branch(conf)


def test_the_loader_registers_an_approve_dag_for_a_proposal_only():
    source = LOADER.read_text()
    assert "def _build_approve_dag(" in source
    assert 'if pipeline_plan.publish == "proposal":' in source
    assert "APPROVE_SUFFIX" in source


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
    ],
)
def test_a_malformed_rejection_is_refused(conf):
    with pytest.raises(ValueError):
        reject_conf(conf)


def test_the_loader_registers_a_reject_dag_for_a_proposal_only():
    source = LOADER.read_text()
    assert "def _build_reject_dag(" in source
    assert 'if pipeline_plan.publish == "proposal":' in source
    assert "REJECT_SUFFIX" in source
