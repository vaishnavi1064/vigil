"""Delay distributions for the fault injectors.

A late event's delay is the thing that decides its fate in the pipeline: shorter than the
watermark's out-of-orderness bound and it is merely reordered, longer and it arrives behind
the watermark, longer still and every window it belonged to has already been scored. So the
distribution is a first-class experimental parameter, and a heavy-tailed one is included
because measured network and retry delays are heavy-tailed: most records are a little late
and a few are very late, and the few are the ones a fixed allowed-lateness cannot absorb.

Every distribution is drawn through a caller-supplied `random.Random`, so a run is
reproducible from its seed, and every draw is clipped to `[min_ms, max_ms]` so a Pareto tail
cannot produce a delay longer than the run itself.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DelayDistribution:
    """A seeded delay sampler, in milliseconds.

    `kind` is one of:
      fixed        -- always `scale_ms`.
      uniform      -- uniform on [min_ms, max_ms].
      exponential  -- min_ms + Exp(mean = scale_ms).
      lognormal    -- min_ms + LogNormal with median `scale_ms` and log-sd `shape`.
      pareto       -- min_ms + scale_ms * (Pareto(alpha = shape) - 1); heavy-tailed, with
                      infinite variance for shape <= 2.
    """

    kind: str
    scale_ms: float = 0.0
    shape: float = 1.0
    min_ms: float = 0.0
    max_ms: float = math.inf

    _KINDS = ("fixed", "uniform", "exponential", "lognormal", "pareto")

    def __post_init__(self) -> None:
        if self.kind not in self._KINDS:
            raise ValueError(f"unknown delay distribution {self.kind!r}; use one of {self._KINDS}")
        if self.min_ms < 0 or self.max_ms < self.min_ms:
            raise ValueError(f"need 0 <= min_ms <= max_ms, got [{self.min_ms}, {self.max_ms}]")
        if self.kind == "uniform" and not math.isfinite(self.max_ms):
            raise ValueError("a uniform delay needs a finite max_ms")
        if self.kind in ("exponential", "lognormal", "pareto") and self.scale_ms <= 0:
            raise ValueError(f"{self.kind} needs scale_ms > 0")
        if self.kind in ("lognormal", "pareto") and self.shape <= 0:
            raise ValueError(f"{self.kind} needs shape > 0")

    def sample(self, rng: random.Random) -> int:
        if self.kind == "fixed":
            raw = self.scale_ms
        elif self.kind == "uniform":
            raw = rng.uniform(self.min_ms, self.max_ms)
        elif self.kind == "exponential":
            raw = self.min_ms + rng.expovariate(1.0 / self.scale_ms)
        elif self.kind == "lognormal":
            raw = self.min_ms + rng.lognormvariate(math.log(self.scale_ms), self.shape)
        else:
            raw = self.min_ms + self.scale_ms * (rng.paretovariate(self.shape) - 1.0)
        return int(round(min(max(raw, self.min_ms), self.max_ms)))

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> DelayDistribution:
        known = {"kind", "scale_ms", "shape", "min_ms", "max_ms"}
        unknown = set(config) - known
        if unknown:
            raise ValueError(f"unknown delay settings {sorted(unknown)}")
        return cls(
            kind=str(config["kind"]),
            scale_ms=float(config.get("scale_ms", 0.0)),
            shape=float(config.get("shape", 1.0)),
            min_ms=float(config.get("min_ms", 0.0)),
            max_ms=float(config.get("max_ms", math.inf)),
        )

    def describe(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": self.kind, "scale_ms": self.scale_ms, "min_ms": self.min_ms}
        if self.kind in ("lognormal", "pareto"):
            out["shape"] = self.shape
        if math.isfinite(self.max_ms):
            out["max_ms"] = self.max_ms
        return out
