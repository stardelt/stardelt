"""The branch an approval publishes (#123 slice 2b-ii)."""
from pathlib import Path

import pytest

from stardelt_pipelines.approve import APPROVE_SUFFIX, approve_branch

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
