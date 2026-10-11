"""The delivery guarantee a run is made under, and what each one means for a reader.

Exactly-once is the platform's default and the claim `docs/CORRECTNESS.md` makes about the
Flink job. At-least-once exists for one reason: the pipeline-fault experiments
(`experiments/pifa/`) need a configuration in which a crash *can* put duplicates in front of
a detector, so that the effect of those duplicates can be measured rather than argued
about. It is never the default and nothing outside those experiments selects it.

The job itself cannot import this package (PyFlink has no wheel for the host, ADR-022), so
the Flink side of each mode is spelled out in `flink/scoring_job.py` and a test holds the
two in step. What lives here is the half that host-side consumers need: which isolation
level reads a topic the way the mode intends.
"""

from __future__ import annotations

from enum import StrEnum


class DeliveryMode(StrEnum):
    """How the Flink job checkpoints and how its sink writes.

    EXACTLY_ONCE: exactly-once checkpoints (unaligned, so barriers do not queue behind
    backpressure), a transactional Kafka sink committed on checkpoint completion, read with
    `read_committed`.

    AT_LEAST_ONCE: at-least-once checkpoints (barriers are not aligned, so an operator's
    snapshot can already include records that arrived after the barrier on one input, and a
    restore replays them again), a plain flushing Kafka sink, read with `read_uncommitted`.
    A crash replays from the last checkpoint and whatever was emitted after it is emitted
    again.
    """

    EXACTLY_ONCE = "exactly_once"
    AT_LEAST_ONCE = "at_least_once"


DEFAULT_DELIVERY_MODE = DeliveryMode.EXACTLY_ONCE


def consumer_isolation(mode: DeliveryMode | str) -> str:
    """The Kafka isolation level a downstream reader uses under this mode.

    read_committed under exactly-once is what turns the transactional sink into an
    exactly-once *read*; reading uncommitted there would surrender the guarantee at the last
    link. Under at-least-once there are no transactions to respect, and the experiments want
    the reader to see exactly what the sink wrote, duplicates included.
    """
    mode = DeliveryMode(mode)
    if mode is DeliveryMode.EXACTLY_ONCE:
        return "read_committed"
    return "read_uncommitted"
