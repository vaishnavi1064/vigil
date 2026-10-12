"""Monte Carlo tables and plots: what duplicates do to the z-score on synthetic series.

    python experiments/pifa/analytic_check.py --trials 50 \
        --out experiments/pifa/results/analytic

For a grid of noise (Gaussian, AR(1) phi 0.8), duplicate rate (0, 1, 5, 10, 20 %), placement
(scatter, burst) and level-shift size (none, 1, 2, 4 sigma), writes `analytic.csv` and one
plot per quantity, with detection rate plotted once per shift size. Numbers only: this
harness exists to check a bound once one is derived, and nothing it produces is a claim in
the docs.
"""

from __future__ import annotations

import argparse
import csv
import itertools
import sys
from pathlib import Path

from vigil.pifa.analytic import Setting, simulate

HERE = Path(__file__).resolve().parent
QUANTITIES = (
    "null_false_alarm_rate",
    "null_mean_z_sd",
    "reference_sd_ratio",
    "reference_mean_shift",
    "detection_rate",
)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--trials", type=int, default=50)
    p.add_argument("--points", type=int, default=3_000)
    p.add_argument("--rates", type=float, nargs="+", default=[0.0, 0.01, 0.05, 0.10, 0.20])
    p.add_argument("--shifts", type=float, nargs="+", default=[1.0, 2.0, 4.0])
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--out", type=Path, default=HERE / "results" / "analytic")
    args = p.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    rows = []
    for (noise, phi), placement, rate, shift in itertools.product(
        (("gaussian", 0.0), ("ar1", 0.8)), ("scatter", "burst"), args.rates, (0.0, *args.shifts)
    ):
        setting = Setting(
            noise=noise,
            phi=phi,
            duplicate_rate=rate,
            placement=placement,
            shift_sigma=shift,
            points=args.points,
        )
        outcome = simulate(setting, args.trials, seed=args.seed)
        rows.append(outcome.as_row())
        print(
            f"{noise:8s} {placement:7s} rate {rate:4.2f} shift {shift:3.1f}: "
            f"FA {outcome.null_false_alarm_rate:.4f} mean_z sd {outcome.null_mean_z_sd:.3f} "
            f"det {outcome.detection_rate}",
            flush=True,
        )
    with (args.out / "analytic.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    _plot(rows, args.out)
    print(f"written to {args.out}")
    return 0


def _plot(rows: list[dict], out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    shifts = sorted({r["shift_sigma"] for r in rows if r["shift_sigma"] > 0})
    plots = [(q, None) for q in QUANTITIES if q != "detection_rate"]
    plots += [("detection_rate", shift) for shift in shifts]
    for quantity, shift_size in plots:
        fig, ax = plt.subplots(figsize=(6, 4))
        for (noise, placement), style in zip(
            itertools.product(("gaussian", "ar1"), ("scatter", "burst")),
            ("-o", "--o", "-s", "--s"),
            strict=True,
        ):
            wanted = shift_size if shift_size is not None else 0.0
            pts = sorted(
                (r["duplicate_rate"], r[quantity])
                for r in rows
                if r["noise"] == noise
                and r["placement"] == placement
                and r["shift_sigma"] == wanted
            )
            if pts:
                ax.plot(
                    [x for x, _ in pts], [y for _, y in pts], style, label=f"{noise}, {placement}"
                )
        ax.set_xlabel("duplicate rate")
        ax.set_ylabel(quantity.replace("_", " "))
        ax.legend(frameon=False, fontsize=8)
        ax.grid(alpha=0.3)
        fig.tight_layout()
        suffix = f"_shift{shift_size:g}" if shift_size is not None else ""
        if shift_size is not None:
            ax.set_title(f"level shift of {shift_size:g} sigma", fontsize=9)
        fig.savefig(out / f"{quantity}{suffix}.png", dpi=120)
        plt.close(fig)


if __name__ == "__main__":
    sys.exit(main())
