"""Clean streams to inject faults into: TSB-AD-U, TSB-AD-M, the solar fleet, a synthetic fleet.

Every source produces the same thing -- readings with a dense per-channel sequence and event
times on a fixed grid anchored at `t0_ms` -- plus labels kept *beside* the stream as anomaly
ranges, never in it (the no-leakage rule: a reading on the wire carries no label, and nothing
that scores a window may read the label table).

**TSB-AD's format, as inspected rather than assumed** (2026-10-11, archives sha256-pinned by
`scripts/fetch_tsb_ad.py`):

  * TSB-AD-U: 870 CSVs, header `Data,Label`, one value column, integer 0/1 labels, all values
    finite, no constant series. Lengths 1,000 to 900,000 points (median 11,361; 33.8 M in
    total), 23 source families (YAHOO 259, UCR 228, WSD 111, ...).
  * TSB-AD-M: 200 CSVs, named feature columns then a trailing `Label`.
  * File names are `{n}_{family}_id_{k}_{domain}_tr_{train}_1st_{first}.csv`: `train` is the
    length of the leading training span, `first` the index of the first labelled point. The
    `first` field is wrong for one series (`032_WSD_id_4`: the name says 11,822, the series
    is 10,686 long and its first anomaly is at 4,272, inside its training span), so anomaly
    positions are always taken from the labels, never from the name.
  * The benchmark ships split lists (`Datasets/TSB-AD-File_List/`): for U, Tuning 48 and
    Eva-Full 822 (together all 870), and a curated Eva of 350; for M, Tuning 20 and Eva 180.

The series carry no timestamps, so event time is index times a configured interval, and
every fault magnitude in milliseconds is relative to that interval.
"""

from __future__ import annotations

import csv
import math
import random
import re
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

from vigil.readings import Reading

REPO = Path(__file__).resolve().parents[3]
DEFAULT_ROOTS = {
    "tsb-ad-u": REPO / "Datasets" / "TSB-AD-U",
    "tsb-ad-m": REPO / "Datasets" / "TSB-AD-M",
}
FILE_LISTS = REPO / "Datasets" / "TSB-AD-File_List"
_SPLIT_FILES = {
    ("tsb-ad-u", "tuning"): "TSB-AD-U-Tuning.csv",
    ("tsb-ad-u", "eval"): "TSB-AD-U-Eva.csv",
    ("tsb-ad-u", "eval-full"): "TSB-AD-U-Eva-Full.csv",
    ("tsb-ad-m", "tuning"): "TSB-AD-M-Tuning.csv",
    ("tsb-ad-m", "eval"): "TSB-AD-M-Eva.csv",
}
_NAME = re.compile(r"^(\d+)_([A-Za-z0-9]+)_id_(\d+)_([A-Za-z]+)_tr_(\d+)_1st_(\d+)$")


@dataclass(frozen=True)
class SeriesMeta:
    series_id: str
    dataset: str
    family: str
    domain: str
    train_points: int
    path: Path

    @classmethod
    def from_path(cls, dataset: str, path: Path) -> SeriesMeta:
        m = _NAME.match(path.stem)
        if m is None:
            raise ValueError(f"{path.name}: not a TSB-AD series name")
        return cls(
            series_id=path.stem,
            dataset=dataset,
            family=m.group(2),
            domain=m.group(4),
            train_points=int(m.group(5)),
            path=path,
        )


@dataclass(frozen=True)
class AnomalyRange:
    """A maximal run of labelled points, as indices [start, end] inclusive."""

    series_id: str
    start: int
    end: int


@dataclass
class ReplaySeries:
    """One series ready to replay: its channels, its device, its values and its labels.

    A multivariate series is one device with one channel per feature, so a stalled or lagging
    source moves every feature together, as a failing machine does.
    """

    meta: SeriesMeta
    values: np.ndarray  # (points, features)
    labels: np.ndarray  # (points,) int8
    feature_names: list[str]
    truncated_from: int | None = None

    @property
    def points(self) -> int:
        return int(self.values.shape[0])

    @property
    def channels(self) -> list[str]:
        if self.values.shape[1] == 1:
            return [self.meta.series_id]
        return [f"{self.meta.series_id}.f{i:03d}" for i in range(self.values.shape[1])]

    @property
    def source(self) -> str:
        return self.meta.series_id

    def anomaly_ranges(self) -> list[AnomalyRange]:
        out = []
        idx = np.flatnonzero(self.labels)
        if idx.size == 0:
            return out
        breaks = np.flatnonzero(np.diff(idx) > 1)
        starts = np.concatenate(([idx[0]], idx[breaks + 1]))
        ends = np.concatenate((idx[breaks], [idx[-1]]))
        return [
            AnomalyRange(self.meta.series_id, int(s), int(e))
            for s, e in zip(starts, ends, strict=True)
        ]


def load_series(meta: SeriesMeta, *, max_points: int = 0, max_features: int = 0) -> ReplaySeries:
    with meta.path.open(newline="", encoding="utf-8") as fh:
        header = next(csv.reader(fh))
    if header[-1] != "Label":
        raise ValueError(
            f"{meta.path.name}: expected a trailing Label column, found {header[-1]!r}"
        )
    data = np.loadtxt(meta.path, delimiter=",", skiprows=1, dtype=np.float64, ndmin=2)
    truncated_from = None
    if max_points and data.shape[0] > max_points:
        truncated_from = int(data.shape[0])
        data = data[:max_points]
    values, labels = data[:, :-1], data[:, -1].astype(np.int8)
    names = header[:-1]
    if max_features and values.shape[1] > max_features:
        # Keep the most variable columns: a constant column carries no signal for any
        # detector, and truncating in file order would be an arbitrary handicap (benchmark.py
        # makes the same choice).
        keep = np.sort(np.argsort(-values.std(axis=0))[:max_features])
        values = values[:, keep]
        names = [names[i] for i in keep]
    return ReplaySeries(meta, values, labels, names, truncated_from)


@dataclass
class DataSelection:
    """Which series a run replays. Every field is a config key under `data:`."""

    dataset: str
    root: Path | None = None
    split: str = "eval"  # tuning | eval | eval-full | all
    families: list[str] = field(default_factory=list)
    series: list[str] = field(default_factory=list)
    limit: int = 0
    max_points: int = 0
    max_features: int = 0
    # Truncation can cut every labelled point off a late-onset series; such a series cannot
    # score recall, so by default it is excluded and the exclusion counted (benchmark G-11).
    require_anomaly: bool = True
    order: str = "name"  # name | random
    seed: int = 0
    interval_ms: int = 1_000

    @classmethod
    def from_config(cls, config: dict) -> DataSelection:
        known = set(cls.__dataclass_fields__)
        unknown = set(config) - known
        if unknown:
            raise ValueError(f"unknown data settings {sorted(unknown)}")
        out = cls(**config)
        if out.root is not None:
            out.root = Path(out.root)
        if out.dataset not in DEFAULT_ROOTS:
            raise ValueError(f"unknown dataset {out.dataset!r}; use one of {sorted(DEFAULT_ROOTS)}")
        if out.split not in ("tuning", "eval", "eval-full", "all"):
            raise ValueError(f"unknown split {out.split!r}")
        return out


def split_members(dataset: str, split: str, file_lists: Path = FILE_LISTS) -> set[str] | None:
    """Series ids in a benchmark split, from the shipped lists. None for 'all'."""
    if split == "all":
        return None
    name = _SPLIT_FILES.get((dataset, split))
    if name is None:
        raise ValueError(f"{dataset} has no {split!r} split")
    path = file_lists / name
    if not path.exists():
        raise FileNotFoundError(
            f"{path} is missing; run `python scripts/fetch_tsb_ad.py --track "
            f"{dataset[-1].upper()}` to fetch the benchmark's split lists"
        )
    with path.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    return {Path(r[0]).stem for r in rows[1:] if r}


@dataclass
class SelectionResult:
    series: list[ReplaySeries]
    excluded_no_anomaly_in_span: list[str]
    considered: int


def select_series(selection: DataSelection, *, file_lists: Path = FILE_LISTS) -> SelectionResult:
    root = selection.root or DEFAULT_ROOTS[selection.dataset]
    if not root.exists():
        raise FileNotFoundError(
            f"{root} is missing; fetch it with scripts/fetch_tsb_ad.py or set data.root"
        )
    members = split_members(selection.dataset, selection.split, file_lists)
    metas = [SeriesMeta.from_path(selection.dataset, p) for p in sorted(root.glob("*.csv"))]
    if members is not None:
        metas = [m for m in metas if m.series_id in members]
    if selection.families:
        wanted = {f.lower() for f in selection.families}
        metas = [m for m in metas if m.family.lower() in wanted]
    if selection.series:
        wanted = set(selection.series)
        metas = [m for m in metas if m.series_id in wanted]
    if selection.order == "random":
        random.Random(f"vigil-pifa-select:{selection.seed}").shuffle(metas)
    considered = len(metas)
    chosen: list[ReplaySeries] = []
    excluded: list[str] = []
    for meta in metas:
        if selection.limit and len(chosen) >= selection.limit:
            break
        series = load_series(
            meta, max_points=selection.max_points, max_features=selection.max_features
        )
        if selection.require_anomaly and not series.labels.any():
            excluded.append(meta.series_id)
            continue
        chosen.append(series)
    return SelectionResult(chosen, excluded, considered)


def to_readings(series_list: list[ReplaySeries], *, interval_ms: int, t0_ms: int) -> list[Reading]:
    """Interleave series on one event-time grid: point i of every series at t0 + i * interval.

    Running series concurrently on a shared clock is what makes a run a fleet rather than a
    queue, and it is what lets one stall or crash land on several series at once.
    """
    out: list[Reading] = []
    longest = max((s.points for s in series_list), default=0)
    columns = [(s, c, j) for s in series_list for j, c in enumerate(s.channels)]
    for i in range(longest):
        ts = t0_ms + i * interval_ms
        for s, channel, j in columns:
            if i < s.points:
                out.append(Reading(channel, seq=i + 1, event_ts_ms=ts, value=float(s.values[i, j])))
    return out


def label_table(series_list: list[ReplaySeries], *, interval_ms: int, t0_ms: int) -> list[dict]:
    """Anomaly ranges in index and event-time terms. Evaluation only."""
    rows = []
    for s in series_list:
        for r in s.anomaly_ranges():
            rows.append(
                {
                    "series_id": r.series_id,
                    "start_index": r.start,
                    "end_index": r.end,
                    "start_ms": t0_ms + r.start * interval_ms,
                    "end_ms": t0_ms + r.end * interval_ms,
                }
            )
    return rows


def series_table(series_list: list[ReplaySeries]) -> list[dict]:
    return [
        {
            "series_id": s.meta.series_id,
            "dataset": s.meta.dataset,
            "family": s.meta.family,
            "domain": s.meta.domain,
            "source_id": s.source,
            "channels": len(s.channels),
            "points": s.points,
            "train_points": s.meta.train_points,
            "truncated_from": s.truncated_from,
            "labelled_points": int(s.labels.sum()),
            "feature_names": "|".join(s.feature_names),
        }
        for s in series_list
    ]


def source_map(series_list: list[ReplaySeries]) -> dict[str, str]:
    """channel -> source (device), for injectors that act on whole devices."""
    return {c: s.source for s in series_list for c in s.channels}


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
    """A recent event-time origin on the window grid.

    Kafka's retention is judged on record timestamps, so a series replayed with event times
    near the epoch would be eligible for deletion the moment it landed.
    """
    import time

    now = int(time.time() * 1000)
    return now - now % grid_ms
