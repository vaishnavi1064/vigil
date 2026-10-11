"""Per-run Kafka topics: every experiment run gets its own, so no run reads another's data."""

from __future__ import annotations

import logging
import time

from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger("vigil.pifa.topics")


def create_topics(bootstrap: str, topics: list[str], partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics(
        [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in topics]
    )
    for future in futures.values():
        try:
            future.result()
        except Exception as exc:  # noqa: BLE001
            if "ALREADY_EXISTS" not in str(exc).upper():
                raise
    # Metadata propagation is asynchronous even on one broker; a producer that races it
    # gets UNKNOWN_TOPIC on its first sends.
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        present = admin.list_topics(timeout=5).topics
        if all(t in present for t in topics):
            return
        time.sleep(0.5)


def delete_topics(bootstrap: str, topics: list[str]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.delete_topics(topics, operation_timeout=30).values():
        try:
            future.result()
        except Exception as exc:  # noqa: BLE001 - leftover topics expire with retention
            log.warning("could not delete topic: %s", exc)


def partition_counts(bootstrap: str, topic: str, group: str) -> dict[int, int]:
    """Records per partition currently in a topic (log end minus start)."""
    from confluent_kafka import Consumer, TopicPartition

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(topic=topic, timeout=10).topics[topic]
    probe = Consumer({"bootstrap.servers": bootstrap, "group.id": group})
    try:
        out = {}
        for p in meta.partitions:
            low, high = probe.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            out[p] = high - low
        return out
    finally:
        probe.close()
