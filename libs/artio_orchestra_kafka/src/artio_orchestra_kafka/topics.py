import re


_SEGMENT = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")


class TopicNames:
    @staticmethod
    def work(tenant_id: str, project_id: str) -> str:
        return "artio-orchestra.{}.{}.work.dispatch".format(
            TopicNames._segment(tenant_id), TopicNames._segment(project_id)
        )

    @staticmethod
    def outcomes(tenant_id: str) -> str:
        return "artio-orchestra.{}.outcomes".format(TopicNames._segment(tenant_id))

    @staticmethod
    def is_outcomes(topic: str) -> bool:
        return topic.startswith("artio-orchestra.") and topic.endswith(".outcomes")

    @staticmethod
    def heartbeats(tenant_id: str) -> str:
        return "artio-orchestra.{}.child-heartbeats".format(TopicNames._segment(tenant_id))

    @staticmethod
    def control(tenant_id: str, project_id: str) -> str:
        return "artio-orchestra.{}.{}.control".format(
            TopicNames._segment(tenant_id), TopicNames._segment(project_id)
        )

    @staticmethod
    def dead_letters(tenant_id: str) -> str:
        return "artio-orchestra.{}.dead-letter".format(TopicNames._segment(tenant_id))

    @staticmethod
    def governance_evidence(tenant_id: str, project_id: str) -> str:
        return "artio-orchestra.{}.{}.governance.evidence".format(
            TopicNames._segment(tenant_id), TopicNames._segment(project_id)
        )

    @staticmethod
    def _segment(value: str) -> str:
        normalized = value.strip().lower()
        if not _SEGMENT.fullmatch(normalized):
            raise ValueError("invalid Kafka topic segment: {!r}".format(value))
        return normalized
