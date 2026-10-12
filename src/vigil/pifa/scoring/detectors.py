"""The offline detectors, one interface per input level.

  * aggregate -- `score(window)` then, if the update gate allows, `update(window)`; state is
    the detector's own (the z-score's decayed reference).
  * raw -- the same per forwarded reading.
  * sequence -- `score_batch(inputs)` over causal contexts; the only state is the context
    history, which the scorer builds and gates (`vigil.pifa.inputs.SequenceContexts`).

The z-score detectors reuse `vigil.detectors.zscore` itself with the live parameters, so the
offline aggregate score is the in-job score on the same window -- the parity test checks it
window by window against what the job emitted. The foundation-model adapters turn a forecast
or a reconstruction into an anomaly score the way the platform's live Chronos detector does:
the largest residual over the window, scaled by the model's own uncertainty where it gives
one (Chronos and TimesFM quantiles) or by the context's spread where it does not (MOMENT).
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field

import numpy as np

from vigil.detectors.zscore import RollingZScoreDetector, Welford
from vigil.pifa.inputs import FiredWindow, InputLevel, SequenceInput
from vigil.pifa.observe import Observation
from vigil.windows import Window

# The 10th-to-90th percentile span of a normal is 2.563 sigma (as in vigil.detectors.foundation).
_P10_P90_TO_SIGMA = 2.563


def as_window(w: FiredWindow) -> Window:
    return Window(
        channel=w.channel,
        start_ms=w.start_ms,
        end_ms=w.end_ms,
        values=w.values,
        event_ts_ms=w.ts,
    )


class AggregateZScore:
    """The live z-score -- window mean and dispersion against a decayed reference."""

    level = InputLevel.AGGREGATE

    def __init__(self, *, decay: float = 0.995, warmup_samples: int = 120, min_points: int = 8):
        self.name = "zscore"
        self.min_points = min_points
        self._detector = RollingZScoreDetector(decay=decay, warmup_samples=warmup_samples)

    def score(self, w: FiredWindow) -> float | None:
        if len(w.values) < self.min_points:
            return None  # the job does not score a thin window either
        result = self._detector.score(as_window(w))
        return None if result is None else result.score

    def update(self, w: FiredWindow) -> None:
        if len(w.values) >= self.min_points:
            self._detector.observe(as_window(w))


class PointZScore:
    """The same rolling statistic, one reading at a time: |x - mean| / sigma against the
    channel's decayed reference, scored before the reading is folded in."""

    level = InputLevel.RAW

    def __init__(self, *, decay: float = 0.995, warmup_samples: int = 120):
        self.name = "zscore-point"
        self.decay = decay
        self.warmup_samples = warmup_samples
        self._refs: dict[str, Welford] = {}

    def score(self, o: Observation) -> float | None:
        ref = self._refs.get(o.channel)
        if ref is None or ref.count < self.warmup_samples or ref.stddev <= 1e-9:
            return None
        return abs(o.value - ref.mean) / ref.stddev

    def update(self, o: Observation) -> None:
        self._refs.setdefault(o.channel, Welford(decay=self.decay)).update(o.value)


@dataclass
class SequenceSettings:
    bucket_ms: int = 1_000
    context_buckets: int = 256
    min_context_buckets: int = 48
    batch_size: int = 64
    device: str = "cpu"
    # fp16 on CUDA (a V100 has no bf16), fp32 on CPU, where fp16 is slow or unsupported.
    half_on_cuda: bool = True
    timings_ms: list[float] = field(default_factory=list)


def _usable(context: np.ndarray, settings: SequenceSettings) -> bool:
    return int(np.count_nonzero(~np.isnan(context))) >= settings.min_context_buckets


def _residual_score(actual: np.ndarray, median: np.ndarray, sigma: np.ndarray) -> float | None:
    present = ~np.isnan(actual)
    if not present.any():
        return None
    residual = np.abs(actual[present] - median[present]) / np.maximum(sigma[present], 1e-6)
    peak = float(np.max(residual))
    return peak if math.isfinite(peak) else None


class _SequenceDetector:
    level = InputLevel.SEQUENCE

    def __init__(self, name: str, settings: SequenceSettings) -> None:
        self.name = name
        self.settings = settings
        self._model = None

    def _dtype(self):
        import torch

        if self.settings.device.startswith("cuda") and self.settings.half_on_cuda:
            return torch.float16
        return torch.float32

    def score_batch(self, inputs: list[SequenceInput]) -> list[float | None]:
        out: list[float | None] = [None] * len(inputs)
        usable = [i for i, x in enumerate(inputs) if _usable(x.context, self.settings)]
        for start in range(0, len(usable), self.settings.batch_size):
            chunk = usable[start : start + self.settings.batch_size]
            t = time.perf_counter()
            scores = self._score_chunk([inputs[i] for i in chunk])
            self.settings.timings_ms.append((time.perf_counter() - t) * 1000.0 / max(len(chunk), 1))
            for i, s in zip(chunk, scores, strict=True):
                out[i] = s
        return out

    def _score_chunk(self, inputs: list[SequenceInput]) -> list[float | None]:
        raise NotImplementedError


class ChronosBolt(_SequenceDetector):
    """Chronos-Bolt forecast of the window from its context; residual over quantile spread."""

    def __init__(self, size: str, settings: SequenceSettings) -> None:
        super().__init__(f"chronos-bolt-{size}", settings)
        self.model_id = f"amazon/chronos-bolt-{size}"

    def _load(self):
        if self._model is None:
            from chronos import BaseChronosPipeline

            self._model = BaseChronosPipeline.from_pretrained(
                self.model_id, device_map=self.settings.device, torch_dtype=self._dtype()
            )
        return self._model

    def _score_chunk(self, inputs):
        import torch

        pipe = self._load()
        horizon = max(len(x.target) for x in inputs)
        quantiles, _ = pipe.predict_quantiles(
            inputs=[torch.tensor(x.context, dtype=torch.float32) for x in inputs],
            prediction_length=horizon,
            quantile_levels=[0.1, 0.5, 0.9],
        )
        q = quantiles.detach().float().cpu().numpy()
        out = []
        for row, x in enumerate(inputs):
            n = len(x.target)
            low, median, high = q[row, :n, 0], q[row, :n, 1], q[row, :n, 2]
            out.append(_residual_score(x.target, median, (high - low) / _P10_P90_TO_SIGMA))
        return out


class TimesFM(_SequenceDetector):
    """TimesFM 2.5 (200M) forecast; residual over its 10th-90th quantile spread.

    Runs in fp32 on every device: the 2.5 torch implementation manages its own dtype and
    was verified in fp32 only (ADR-067).
    """

    def __init__(self, settings: SequenceSettings) -> None:
        super().__init__("timesfm-2.5", settings)

    def _load(self):
        if self._model is None:
            import timesfm

            model = timesfm.TimesFM_2p5_200M_torch.from_pretrained(
                "google/timesfm-2.5-200m-pytorch", torch_compile=False
            )
            model.compile(
                timesfm.ForecastConfig(
                    max_context=self.settings.context_buckets,
                    max_horizon=128,
                    normalize_inputs=True,
                    per_core_batch_size=self.settings.batch_size,
                    use_continuous_quantile_head=True,
                )
            )
            self._model = model
        return self._model

    def _score_chunk(self, inputs):
        model = self._load()
        horizon = max(len(x.target) for x in inputs)
        _, quantiles = model.forecast(horizon=horizon, inputs=[x.context for x in inputs])
        out = []
        for row, x in enumerate(inputs):
            n = len(x.target)
            # Channel 0 is the mean; 1..9 are the 10th..90th percentiles.
            low, median, high = quantiles[row, :n, 1], quantiles[row, :n, 5], quantiles[row, :n, 9]
            out.append(_residual_score(x.target, median, (high - low) / _P10_P90_TO_SIGMA))
        return out


class Moment(_SequenceDetector):
    """MOMENT-1 reconstruction of [context, window] with the window's own buckets included;
    residual over the window, scaled by the context's spread (MOMENT gives no quantiles)."""

    SEQ_LEN = 512

    def __init__(self, size: str, settings: SequenceSettings) -> None:
        super().__init__(f"moment-{size}", settings)
        self.model_id = f"AutonLab/MOMENT-1-{size}"

    def _load(self):
        if self._model is None:
            from momentfm import MOMENTPipeline

            model = MOMENTPipeline.from_pretrained(
                self.model_id, model_kwargs={"task_name": "reconstruction"}
            )
            model.init()
            model.eval()
            model.to(self.settings.device, dtype=self._dtype())
            self._model = model
        return self._model

    def _score_chunk(self, inputs):
        import torch

        model = self._load()
        rows, masks, spans = [], [], []
        for x in inputs:
            series = np.concatenate([x.context, x.target])[-self.SEQ_LEN :]
            observed = ~np.isnan(series)
            filled = series.copy()
            if observed.any():
                # Missing buckets are filled for the network and masked out of its input.
                idx = np.where(observed, np.arange(len(series)), -1)
                np.maximum.accumulate(idx, out=idx)
                first = int(np.argmax(observed))
                idx[idx < 0] = first
                filled = series[idx]
            pad = self.SEQ_LEN - len(filled)
            rows.append(np.concatenate([np.zeros(pad), filled]))
            masks.append(np.concatenate([np.zeros(pad), observed.astype(float)]))
            spans.append(len(x.target))
        x_enc = torch.tensor(np.stack(rows), dtype=self._dtype(), device=self.settings.device)
        mask = torch.tensor(np.stack(masks), dtype=self._dtype(), device=self.settings.device)
        with torch.no_grad():
            rec = model(x_enc=x_enc.unsqueeze(1), input_mask=mask).reconstruction
        rec = rec.squeeze(1).float().cpu().numpy()
        out = []
        for row, x, n in zip(range(len(inputs)), inputs, spans, strict=True):
            sigma = float(np.nanstd(x.context)) if np.isfinite(np.nanstd(x.context)) else 0.0
            target_rec = rec[row, -n:]
            out.append(_residual_score(x.target, target_rec, np.full(n, max(sigma, 1e-6))))
        return out


DETECTORS = (
    "zscore",
    "zscore-point",
    "chronos-bolt-tiny",
    "chronos-bolt-small",
    "chronos-bolt-base",
    "timesfm-2.5",
    "moment-large",
)


def build_detector(name: str, settings: SequenceSettings | None = None):
    settings = settings or SequenceSettings()
    if name == "zscore":
        return AggregateZScore()
    if name == "zscore-point":
        return PointZScore()
    if name.startswith("chronos-bolt-"):
        return ChronosBolt(name.removeprefix("chronos-bolt-"), settings)
    if name == "timesfm-2.5":
        return TimesFM(settings)
    if name.startswith("moment-"):
        return Moment(name.removeprefix("moment-"), settings)
    raise ValueError(f"unknown detector {name!r}; use one of {DETECTORS}")
