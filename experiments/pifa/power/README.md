# ADR-080 power calculation

The numbers behind ADR-080 (`docs/DECISIONS.md`): how many Eva series the full matrix needs (N = 60), the Holm family size it is planned for (C <= 10), and why R = 2. Every script prints to stdout. The `.out` files here are the expected output; a re-run reproduces them byte for byte.

| Script | Expected output | Runtime (16-core laptop) | What it computes |
|---|---|---|---|
| `power.py` | `power.out` | ~4 min | RQ1 power for N in {20, 30, 40, 60, 80} and C in {5, 10, 20}, 10,000 sims per cell; the derived binomial check; the smallest N per effect; the minimum detectable prevalence |
| `repeats_rq4.py` | `repeats_rq4.out` | ~2 min | repeat spread against between-series spread (the case for R = 2); supplementary RQ4 power for point-level CAAS, 2,000 sims per cell |
| `eva_pool.py` | `eva_pool.out` | ~1 min | how many TSB-AD-U series per split pass the pilot's selection rule, by family (Tuning 24, Eva 159, Eva-Full 332) |
| `pick_eva60.py` | `pick_eva60.out`, `eva60.txt` | ~1 min | the full matrix's 60 Eva series by ADR-080's rule: one per family, the rest by largest remainder, drawn within each family with `random.Random("vigil-pifa-eva60:20261011:<family>")` |

## Run

From the repository root, with the project venv:

```
python experiments/pifa/power/power.py [--reanalyse] > power.out
python experiments/pifa/power/repeats_rq4.py > repeats_rq4.out   # after power.py
python experiments/pifa/power/eva_pool.py > eva_pool.out
python experiments/pifa/power/pick_eva60.py > pick_eva60.out    # also writes eva60.txt
```

## Inputs

- **Pilot:** `experiments/pifa/results/pilot/per_series.csv` and `repeats.csv`, committed in `a387c78`. The floor is `u10-clean-eo`, and each series is averaged over its 5 repeats.
- **B-check and bcheck2:**
  - **Source:** `experiments/pifa/runs/{bcheck,bcheck2}/` and `scores/{bcheck,bcheck2}/`, which are git-ignored and exist on the laptop only. Configs are `77eefe7` and `db92b53`, one repeat each.
  - **Re-analysis:** `power.py` re-analyses them with `vigil.pifa.analysis.analyze` (default grid, no floor) into `analysis/{bcheck,bcheck2}/`, which is committed. It does this only when that directory is missing, or with `--reanalyse`.
  - **No floor run:** their excess is taken over a floor of 0, the pilot's measured value.
- **`eva_pool.py`:** reads TSB-AD-U from `Datasets/TSB-AD-U/` and the benchmark's split lists from `Datasets/TSB-AD-File_List/`. Fetch both with `scripts/fetch_tsb_ad.py --track U`.

## Seeds

- **`power.py` resampling:** `numpy.random.default_rng([20261107, effect index, N])`.
- **`repeats_rq4.py` resampling:** `default_rng([20261107, crc32("<check>|<condition>|<baseline>")])`.
- **The decision:** `vigil.pifa.metrics.paired_test`, with its own fixed seed 0 for the 10,000 sign-flip permutations and the 2,000 bootstrap resamples, exactly as `effect.csv` and `paired.csv` are computed.

## Reproduction

- The scripts were first run from the session scratchpad on 2026-11-07, producing the numbers in ADR-080 (`dd8c909`).
- Moved here on 2026-11-08 and re-run from a clean `--reanalyse`:
  - `power.out` and `repeats_rq4.out` are byte-identical to the originals.
  - The re-analysed `per_series.csv` files are byte-identical to the originals.
  - `eva_pool.out` reproduces the counts quoted in ADR-080.
