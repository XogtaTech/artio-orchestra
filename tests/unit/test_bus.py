import pytest

from artio_orchestra_kafka import InMemoryBus, TopicNames


def test_unacknowledged_record_is_redelivered() -> None:
    bus = InMemoryBus()
    topic = TopicNames.work("xogta", "finance")
    published = bus.publish(topic, "finance", b"work")

    first_delivery = bus.poll(topic, "finance-agent")
    second_delivery = bus.poll(topic, "finance-agent")

    assert first_delivery == published
    assert second_delivery == published


def test_acknowledgement_advances_only_that_consumer_group() -> None:
    bus = InMemoryBus()
    topic = TopicNames.work("xogta", "finance")
    first = bus.publish(topic, "finance", b"first")
    second = bus.publish(topic, "finance", b"second")

    bus.acknowledge(first, "agent-a")

    assert bus.poll(topic, "agent-a") == second
    assert bus.poll(topic, "agent-b") == first


def test_offsets_must_be_acknowledged_in_order() -> None:
    bus = InMemoryBus()
    topic = TopicNames.outcomes("xogta")
    bus.publish(topic, "finance", b"first")
    second = bus.publish(topic, "finance", b"second")

    with pytest.raises(ValueError, match="expected 0"):
        bus.acknowledge(second, "master")


@pytest.mark.parametrize("segment", ["", "UPPER CASE", "tenant/escape", "*wildcard"])
def test_topic_segments_are_validated(segment: str) -> None:
    with pytest.raises(ValueError, match="topic segment"):
        TopicNames.work(segment, "finance")
