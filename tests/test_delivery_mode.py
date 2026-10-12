"""The delivery-mode toggle: exactly-once stays the default and stays intact.

The Flink job cannot be imported here (no PyFlink wheel for this platform), so its half of
each mode is checked structurally against its source, as `tests/test_flink_parity.py` does.
What these tests pin is the property that matters most: every weakening lives in the
at-least-once branch, and nothing about the exactly-once path depends on the toggle having
been added. Whether Flink actually behaves differently under the two modes is the
integration test's job (`tests/test_delivery_mode_crash.py`).
"""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import pytest

from vigil.delivery import DEFAULT_DELIVERY_MODE, DeliveryMode, consumer_isolation
from vigil.detectors.window_scores import (
    committed_only_consumer_config,
    window_score_consumer_config,
)
from vigil.pifa.delivery_check import ScoreDuplicateTally

JOB = Path(__file__).resolve().parents[1] / "flink" / "scoring_job.py"
SOURCE = JOB.read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


def _parents(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    parents = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    return parents


PARENTS = _parents(TREE)


def _calls(attr: str) -> list[ast.Call]:
    return [
        n
        for n in ast.walk(TREE)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == attr
    ]


def _branch(node: ast.AST) -> str | None:
    """'eo' if the node sits in the body of `if exactly_once(args)`, 'alo' if in its else."""
    child = node
    parent = PARENTS.get(child)
    while parent is not None:
        if isinstance(parent, ast.If) and "exactly_once(args)" in ast.unparse(parent.test):
            if child in parent.body:
                return "eo"
            if child in parent.orelse:
                return "alo"
        child, parent = parent, PARENTS.get(parent)
    return None


def _contains(node: ast.AST, text: str) -> bool:
    return text in ast.unparse(node)


# -- the shared definition ---------------------------------------------------------------


def test_exactly_once_is_the_default():
    assert DEFAULT_DELIVERY_MODE is DeliveryMode.EXACTLY_ONCE


def test_each_mode_reads_with_the_isolation_level_it_needs():
    assert consumer_isolation(DeliveryMode.EXACTLY_ONCE) == "read_committed"
    assert consumer_isolation("at_least_once") == "read_uncommitted"


def test_an_unknown_mode_is_refused_rather_than_defaulted():
    with pytest.raises(ValueError):
        consumer_isolation("effectively_once")


def test_the_exactly_once_reader_is_the_committed_only_reader_unchanged():
    eo = window_score_consumer_config("b:1", "g", True, DeliveryMode.EXACTLY_ONCE)
    assert eo == committed_only_consumer_config("b:1", "g", True)


def test_the_at_least_once_reader_sees_what_the_sink_wrote():
    alo = window_score_consumer_config("b:1", "g", True, DeliveryMode.AT_LEAST_ONCE)
    assert alo["isolation.level"] == "read_uncommitted"
    assert {k: v for k, v in alo.items() if k != "isolation.level"} == {
        k: v
        for k, v in committed_only_consumer_config("b:1", "g", True).items()
        if k != "isolation.level"
    }


# -- the job's half of each mode -------------------------------------------------------


def test_the_job_defaults_to_exactly_once():
    assert re.search(
        r'"--delivery-mode",\s*choices=\("exactly_once", "at_least_once"\),\s*'
        r'default="exactly_once"',
        SOURCE,
    )


def test_the_job_offers_exactly_the_modes_the_platform_defines():
    choices = re.search(r'"--delivery-mode",\s*choices=\(([^)]*)\)', SOURCE).group(1)
    offered = {c.strip().strip('"') for c in choices.split(",") if c.strip()}
    assert offered == {m.value for m in DeliveryMode}


def test_exactly_once_checkpointing_is_on_the_exactly_once_branch_only():
    calls = _calls("enable_checkpointing")
    assert len(calls) == 2
    by_branch = {_branch(c): ast.unparse(c) for c in calls}
    assert "CheckpointingMode.EXACTLY_ONCE" in by_branch["eo"]
    assert "CheckpointingMode.AT_LEAST_ONCE" in by_branch["alo"]


def test_unaligned_checkpoints_are_never_enabled_for_at_least_once():
    # Flink supports unaligned checkpoints only in exactly-once mode; at-least-once never
    # waits on alignment, so enabling them there would be at best meaningless.
    calls = _calls("enable_unaligned_checkpoints")
    assert calls, "exactly-once must still use unaligned checkpoints"
    assert all(_branch(c) == "eo" for c in calls)


def test_the_source_reads_committed_only_under_exactly_once():
    calls = [c for c in _calls("set_property") if _contains(c, "isolation.level")]
    by_branch = {_branch(c): ast.unparse(c) for c in calls}
    assert set(by_branch) == {"eo", "alo"}
    assert "read_committed" in by_branch["eo"]
    assert "read_uncommitted" in by_branch["alo"]


def test_the_sink_is_transactional_only_under_exactly_once():
    guarantees = {_branch(c): ast.unparse(c) for c in _calls("set_delivery_guarantee")}
    assert "DeliveryGuarantee.EXACTLY_ONCE" in guarantees["eo"]
    assert "DeliveryGuarantee.AT_LEAST_ONCE" in guarantees["alo"]
    assert all(_branch(c) == "eo" for c in _calls("set_transactional_id_prefix"))


# -- reading the result ------------------------------------------------------------------


def _score(channel: str, start: int, value: float) -> bytes:
    return json.dumps(
        {
            "detector": "flink-zscore",
            "channel": channel,
            "window_start_ms": start,
            "window_end_ms": start + 30_000,
            "score": value,
        }
    ).encode()


def test_a_clean_stream_has_no_duplicates():
    tally = ScoreDuplicateTally()
    for start in (0, 10_000, 20_000):
        tally.add(_score("a", start, 1.0))
        tally.add(_score("b", start, 2.0))
    assert tally.records == 6
    assert tally.distinct_windows == 6
    assert tally.duplicate_records == 0
    assert tally.duplicate_windows == 0


def test_a_replayed_window_is_counted_once_per_extra_delivery():
    tally = ScoreDuplicateTally()
    for _ in range(3):
        tally.add(_score("a", 0, 1.5))
    tally.add(_score("a", 10_000, 1.0))
    assert tally.duplicate_records == 2
    assert tally.duplicate_windows == 1
    assert tally.duplicate_windows_with_different_scores == 0


def test_a_repeat_with_a_different_score_is_told_apart_from_an_identical_one():
    # Identical: the sink re-emitted a deterministic recomputation. Different: the restored
    # state had already absorbed records the source then replayed.
    tally = ScoreDuplicateTally()
    tally.add(_score("a", 0, 1.5))
    tally.add(_score("a", 0, 1.5))
    tally.add(_score("b", 0, 2.0))
    tally.add(_score("b", 0, 2.7))
    assert tally.duplicate_windows == 2
    assert tally.duplicate_windows_with_different_scores == 1


def test_a_late_fired_revision_is_counted_apart_and_never_as_a_duplicate():
    tally = ScoreDuplicateTally()
    tally.add(_score("a", 0, 1.0))
    revision = json.loads(_score("a", 0, 1.4))
    revision["revision"] = 1
    tally.add(json.dumps(revision).encode())
    assert tally.revisions == 1
    assert tally.duplicate_windows == 0


def test_malformed_records_are_counted_not_tallied():
    tally = ScoreDuplicateTally()
    tally.add(b"not json")
    tally.add(_score("a", 0, 1.0))
    assert tally.malformed == 1
    assert tally.records == 1
