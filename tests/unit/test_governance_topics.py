import pytest

from artio_orchestra_kafka import TopicNames


def test_governance_evidence_topic_is_tenant_and_project_scoped() -> None:
    assert TopicNames.governance_evidence("Xogta", "Finance") == (
        "artio-orchestra.xogta.finance.governance.evidence"
    )

    with pytest.raises(ValueError, match="invalid Kafka topic segment"):
        TopicNames.governance_evidence("xogta", "finance/other")