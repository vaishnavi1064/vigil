"""The duplicate-simulation harness: placements are exact, runs reproduce, zero is a no-op."""

from __future__ import annotations

import random

import numpy as np
import pytest

from vigil.pifa.analytic import Setting, simulate, with_duplicates


def setting(**kw):
    base = dict(
        noise="gaussian",
        phi=0.0,
        duplicate_rate=0.1,
        placement="scatter",
        shift_sigma=0.0,
        points=1_000,
    )
    return Setting(**(base | kw))


def test_scatter_repeats_exactly_the_rate_each_once_right_after_itself():
    values = np.arange(1_000, dtype=float)
    out, origin = with_duplicates(values, setting(), random.Random(1))
    assert len(out) == 1_100
    assert (np.bincount(origin) <= 2).all() and (np.bincount(origin) == 2).sum() == 100
    assert (out == values[origin]).all()
    assert (np.diff(origin) >= 0).all()  # a copy follows its original immediately


def test_burst_resends_whole_spans_after_themselves():
    values = np.arange(1_000, dtype=float)
    out, origin = with_duplicates(
        values, setting(placement="burst", burst_len=20), random.Random(2)
    )
    assert len(out) == 1_100  # 100 samples in five spans of 20
    repeats = np.flatnonzero(np.diff(origin) < 0)
    assert len(repeats) == 5
    assert all(origin[i] - origin[i + 1] == 19 for i in repeats)


def test_rate_zero_changes_nothing():
    outcome = simulate(setting(duplicate_rate=0.0), trials=3)
    assert outcome.reference_mean_shift == 0.0
    assert outcome.reference_sd_ratio == pytest.approx(1.0)


def test_a_simulation_reproduces_from_its_seed():
    a = simulate(setting(shift_sigma=4.0), trials=3, seed=7)
    b = simulate(setting(shift_sigma=4.0), trials=3, seed=7)
    assert a.as_row() == b.as_row()


def test_an_unknown_placement_is_refused():
    with pytest.raises(ValueError):
        with_duplicates(np.zeros(10), setting(placement="sprinkle"), random.Random(0))
