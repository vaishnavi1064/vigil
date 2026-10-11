"""Clean streams to inject faults into.

Every source here produces the same thing: readings with a dense per-channel sequence and
event times on a fixed grid anchored at `t0_ms`, plus labels kept *beside* the stream, never
in it. The anchor matters for a practical reason as well as a methodological one: Kafka's
retention is judged on record timestamps, so a series replayed with event times near the
epoch would be eligible for deletion the moment it landed.
"""

from __future__ import annotations

import math
import random

from vigil.readings import Reading


def ar1_fleet(
    *,
    channels: int,
    points: int,
    interval_ms: int,
    t0_ms: int,
    seed: int,
    phi: float = 0.8,
    sigma: float = 1.0,
) -> list[Reading]:
    """Stationary AR(1) noise per channel, interleaved in event-time order.

    The innovation is scaled by sqrt(1 - phi^2) so the stationary variance is `sigma^2`
    whatever the persistence, as in the synthetic fleet (ADR-014). Unlabelled: this is the
    fault-plumbing source, not a detection benchmark.
    """
    rng = random.Random(seed)
    scale = sigma * math.sqrt(1.0 - phi * phi)
    state = [rng.gauss(0.0, sigma) for _ in range(channels)]
    out: list[Reading] = []
    for i in range(points):
        ts = t0_ms + i * interval_ms
        for c in range(channels):
            state[c] = phi * state[c] + rng.gauss(0.0, scale)
            out.append(Reading(f"ar1-{c:02d}", seq=i + 1, event_ts_ms=ts, value=state[c]))
    return out


def anchor_now(grid_ms: int = 60_000) -> int:
    """A recent event-time origin on the window grid."""
    import time

    now = int(time.time() * 1000)
    return now - now % grid_ms
