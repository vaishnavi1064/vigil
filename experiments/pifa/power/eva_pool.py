"""How many TSB-AD-U series per split pass the pilot's selection rule, by family (ADR-080).

Rule (configs/pilot.yaml): the first labelled anomaly, read from the labels, at or after the
training span and before the 6,000-point cut. Checked by reproducing ADR-082's count of 24 on
Tuning.
"""

from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd

from vigil.pifa.datasets import DEFAULT_ROOTS, SeriesMeta, split_members

CUT = 6000
SPLITS = ("tuning", "eval", "eval-full")


def passing_series():
    root = DEFAULT_ROOTS["tsb-ad-u"]
    metas = [SeriesMeta.from_path("tsb-ad-u", p) for p in sorted(root.glob("*.csv"))]
    out = {}
    for m in metas:
        labels = pd.read_csv(m.path, usecols=["Label"])["Label"].to_numpy()
        idx = np.flatnonzero(labels[:CUT] > 0)
        out[m.series_id] = (m, bool(idx.size) and idx[0] >= m.train_points)
    return out


def main():
    series = passing_series()
    members = {split: split_members("tsb-ad-u", split) for split in SPLITS}
    for split in SPLITS:
        ok = sorted(s for s in members[split] if s in series and series[s][1])
        families = Counter(series[s][0].family for s in ok)
        print(
            f"{split}: {len(members[split])} series, {len(ok)} pass; "
            f"families {len(families)}: {dict(sorted(families.items()))}"
        )
    tun, eva, full = (members[s] for s in SPLITS)
    print(
        "eval within eval-full:",
        eva <= full,
        "| eval & tuning:",
        len(eva & tun),
        "| eval-full & tuning:",
        len(full & tun),
    )


if __name__ == "__main__":
    main()
