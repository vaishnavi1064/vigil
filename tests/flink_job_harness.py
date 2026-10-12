"""Run the real Flink job's process function against an emulated keyed timer service.

PyFlink has no wheel for this platform, so `flink/scoring_job.py` cannot be imported as is.
This loads the actual file with PyFlink's modules replaced by inert stand-ins, then drives
`WindowedZScore` the way Flink's keyed operator does: per-key value state, event-time timers
that are deduplicated per (key, timestamp), and that fire -- in timestamp order -- when a
*rising* watermark reaches them, including timers registered at a time the watermark has
already passed.

What this tests is the job's own logic under those timer semantics. It is not Flink: it has
no network, no checkpoints, no parallelism and no bundling, and nothing proved here about
timing transfers to the cluster. The cluster runs (`vigil.pifa.pipeline_run`) are where the
same behaviour is checked for real.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from contextlib import contextmanager
from pathlib import Path

JOB = Path(__file__).resolve().parents[1] / "flink" / "scoring_job.py"
LONG_MIN = -(2**63)

_MODULES = [
    "pyflink",
    "pyflink.common",
    "pyflink.common.serialization",
    "pyflink.common.watermark_strategy",
    "pyflink.datastream",
    "pyflink.datastream.checkpoint_config",
    "pyflink.datastream.connectors",
    "pyflink.datastream.connectors.kafka",
    "pyflink.datastream.functions",
    "pyflink.datastream.state",
]


class _Inert:
    """Stands in for any PyFlink name the process function does not touch."""

    def __init__(self, *args, **kwargs):
        self.args = args

    def __getattr__(self, _name):
        return _Inert()

    def __call__(self, *args, **kwargs):
        return _Inert()


class _StubModule(types.ModuleType):
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return _Inert()


class ValueStateDescriptor:
    def __init__(self, name, _type_info):
        self.name = name


class KeyedProcessFunction:
    pass


class TimestampAssigner:
    pass


class OutputTag:
    def __init__(self, tag_id, _type_info=None):
        self.tag_id = tag_id


@contextmanager
def _stubbed_pyflink():
    saved = {name: sys.modules.get(name) for name in _MODULES}
    try:
        for name in _MODULES:
            sys.modules[name] = _StubModule(name)
        sys.modules["pyflink.datastream.functions"].KeyedProcessFunction = KeyedProcessFunction
        sys.modules["pyflink.datastream.state"].ValueStateDescriptor = ValueStateDescriptor
        sys.modules["pyflink.common.watermark_strategy"].TimestampAssigner = TimestampAssigner
        sys.modules["pyflink.datastream"].OutputTag = OutputTag
        yield
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def load_job():
    with _stubbed_pyflink():
        spec = importlib.util.spec_from_file_location("vigil_flink_scoring_job", JOB)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class _ValueState:
    def __init__(self, harness, name):
        self.harness, self.name = harness, name

    def value(self):
        return self.harness.state.get((self.harness.key, self.name))

    def update(self, v):
        self.harness.state[(self.harness.key, self.name)] = v

    def clear(self):
        self.harness.state.pop((self.harness.key, self.name), None)


class _RuntimeContext:
    def __init__(self, harness, attempt):
        self.harness, self.attempt = harness, attempt

    def get_state(self, descriptor):
        return _ValueState(self.harness, descriptor.name)

    def get_attempt_number(self):
        return self.attempt

    def get_index_of_this_subtask(self):
        return 0


class _TimerService:
    def __init__(self, harness):
        self.harness = harness

    def register_event_time_timer(self, ts):
        self.harness.timers.add((self.harness.key, ts))

    def current_watermark(self):
        return self.harness.watermark

    def current_processing_time(self):
        return self.harness.processing_ms


class _Context:
    def __init__(self, harness):
        self.harness = harness
        self._timers = _TimerService(harness)

    def timer_service(self):
        return self._timers

    def get_current_key(self):
        return self.harness.key


class KeyedHarness:
    """One keyed operator instance. Outputs are split into scores and side outputs."""

    def __init__(self, function, attempt: int = 0):
        self.fn = function
        self.state: dict = {}
        self.timers: set[tuple[str, int]] = set()
        self.watermark = LONG_MIN
        self.processing_ms = 0
        self.key: str | None = None
        self.scores: list[dict] = []
        self.side: list[dict] = []  # per-reading observations
        self.windows: list[dict] = []  # fired-window records
        function.open(_RuntimeContext(self, attempt))
        self.ctx = _Context(self)

    def _collect(self, produced):
        for item in produced or ():
            if isinstance(item, tuple):
                target = self.windows if item[0].tag_id == "windows" else self.side
                target.append(json.loads(item[1]))
            else:
                self.scores.append(json.loads(item))

    def send(self, channel: str, seq: int, ts: int, value: float) -> None:
        self.key = channel
        self.processing_ms += 1
        record = json.dumps({"channel": channel, "seq": seq, "ts": ts, "value": value})
        self._collect(self.fn.process_element(record, self.ctx))

    def advance(self, watermark: int) -> None:
        """A watermark arrives. Flink only forwards a watermark that rises."""
        if watermark <= self.watermark:
            return
        self.watermark = watermark
        while True:
            due = sorted((ts, key) for key, ts in self.timers if ts <= watermark)
            if not due:
                return
            ts, key = due[0]
            self.timers.discard((key, ts))
            self.key = key
            self._collect(self.fn.on_timer(ts, self.ctx))
