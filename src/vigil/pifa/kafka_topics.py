"""Per-run Kafka topics: every experiment run gets its own, so no run reads another's data."""

from __future__ import annotations

import logging
import time
from collections import Counter

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger("vigil.pifa.topics")


class RunTopicsError(RuntimeError):
    """A run's topics could not be made new and empty, so the run would read records it did
    not send."""


def recreate_topics(
    bootstrap: str, partitions_by_topic: dict[str, int], *, deletion_timeout_s: float = 60.0
) -> list[str]:
    """Create a run's topics, empty, and check that they are.

    `create_topics` accepts a topic that already exists, and the job's source and the live
    reader both start from the earliest offset, so a topic left by a failed attempt would be
    read as part of the run that reuses its name -- and with no kill configured every extra
    record looks like a delivery (G-25). Leftovers are deleted first and creation waits until
    the broker no longer lists them; then every partition's end offset must be 0, read once
    the new partitions have leaders (within the same deadline as creation). Returns the
    leftovers that were removed.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap})
    names = list(partitions_by_topic)
    leftovers = sorted(t for t in names if t in admin.list_topics(timeout=10).topics)
    if leftovers:
        log.warning("deleting %d leftover topics: %s", len(leftovers), leftovers)
        for future in admin.delete_topics(leftovers, operation_timeout=30).values():
            future.result()
        deadline = time.monotonic() + deletion_timeout_s
        while any(t in admin.list_topics(timeout=10).topics for t in leftovers):
            if time.monotonic() >= deadline:
                raise RunTopicsError(
                    f"leftover topics still listed {deletion_timeout_s:.0f} s after deletion: "
                    f"{leftovers}"
                )
            time.sleep(0.5)
    pending = dict(partitions_by_topic)
    deadline = time.monotonic() + 15
    while pending:
        futures = admin.create_topics(
            [NewTopic(t, num_partitions=n, replication_factor=1) for t, n in pending.items()]
        )
        for topic, future in futures.items():
            try:
                future.result()
                del pending[topic]
            except KafkaException as exc:
                # A deleted topic can still be finishing its deletion just after the broker
                # stops listing it. That is the only "already exists" waited out, and only
                # until the deadline; it is never taken as a topic to reuse.
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
        if pending:
            if time.monotonic() >= deadline:
                raise RunTopicsError(f"could not create {sorted(pending)}: they still exist")
            time.sleep(0.5)
    while not all(t in admin.list_topics(timeout=5).topics for t in names):
        if time.monotonic() >= deadline:
            raise RunTopicsError(f"created topics not yet listed by the broker: {names}")
        time.sleep(0.5)
    group = f"pifa-fresh-{int(time.time() * 1000)}"
    written = {}
    for topic in names:
        ends = _settled_end_offsets(bootstrap, topic, group, deadline)
        if any(ends.values()):
            written[topic] = ends
    if written:
        raise RunTopicsError(f"new topics are not empty (end offsets per partition): {written}")
    return leftovers


# A topic is listed before every one of its partitions has a leader the client can reach, and
# a watermark request in that gap is refused. On 2026-11-03 that refusal stopped two of three
# Stage-1 runs within a second of their topics being created. Only these two codes mean "not
# settled yet"; anything else is a real fault and is raised as it was.
_SETTLING = (KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.UNKNOWN_TOPIC_OR_PART)


def _settled_end_offsets(bootstrap: str, topic: str, group: str, deadline: float) -> dict[int, int]:
    """`end_offsets` for a just-created topic, waiting out leader election until `deadline`.

    Waiting changes when the emptiness check is answered, never what it accepts: the offsets
    returned are the broker's, and the caller still refuses any that are not 0.
    """
    delay = 0.1
    # Each refusal is logged with its reason, and the total once the probe answers, so a run
    # that waited for its leaders says so (ADR-083's build list).
    retries: Counter[str] = Counter()
    while True:
        try:
            offsets = end_offsets(bootstrap, topic, group)
        except KafkaException as exc:
            error = exc.args[0]
            if error.code() not in _SETTLING:
                raise
            retries[error.name()] += 1
            if time.monotonic() >= deadline:
                raise RunTopicsError(
                    f"{topic}: partition leaders not settled by the deadline ({error.name()}, "
                    f"{retries.total()} retries)"
                ) from exc
            log.info(
                "%s: probe refused (%s), retry %d in %.1f s",
                topic,
                error.name(),
                retries.total(),
                delay,
            )
            time.sleep(delay)
            delay = min(delay * 2, 2.0)
            continue
        if retries:
            reasons = ", ".join(f"{name} x{n}" for name, n in sorted(retries.items()))
            log.info(
                "%s: partition leaders settled after %d retries (%s)",
                topic,
                retries.total(),
                reasons,
            )
        return offsets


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


def _watermarks(bootstrap: str, topic: str, group: str) -> dict[int, tuple[int, int]]:
    from confluent_kafka import Consumer, TopicPartition

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(topic=topic, timeout=10).topics[topic]
    probe = Consumer({"bootstrap.servers": bootstrap, "group.id": group})
    try:
        return {
            p: probe.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            for p in meta.partitions
        }
    finally:
        probe.close()


def partition_counts(bootstrap: str, topic: str, group: str) -> dict[int, int]:
    """Records per partition currently in a topic (log end minus start)."""
    return {p: high - low for p, (low, high) in _watermarks(bootstrap, topic, group).items()}


def end_offsets(bootstrap: str, topic: str, group: str) -> dict[int, int]:
    """The log end offset of every partition: 0 everywhere only if nothing was ever written."""
    return {p: high for p, (_, high) in _watermarks(bootstrap, topic, group).items()}
