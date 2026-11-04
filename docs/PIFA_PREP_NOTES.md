# PIFA prep notes (DRAFT)

> **DRAFT.** Facts from one local prep session, 2026-11-03, branch `pifa`, laptop only (nothing
> was run on Explorer). Nothing here is a paper result: no detector has been scored against
> labelled outcomes. No recommendations; every choice below is the architect's.
>
> Labels used throughout:
> **VERIFIED** -- shown by the code and by command output on this machine.
> **DERIVED** -- algebra, not measured.
> **SIMULATED** -- Monte Carlo, not the pipeline.
> **UNVERIFIED** -- inferred, or not checked; listed again in section 9.

Commits made in this session: `f26779b` (two smoke configs), `6a20735` (pre-run topic probe
fix), and the commit adding this file. Nothing was pushed.

---

## 0. Provenance

Explorer holds commit `4a11fd8` (`~/vigil-pifa-code/COMMIT` read over ssh during the audit
earlier the same day). The code Stage 2 runs on Explorer is unchanged since then:

```
$ git diff --stat 4a11fd8 HEAD -- src/vigil/pifa/scoring src/vigil/caas src/vigil/detectors
(no output, exit 0)
```

HEAD was `6a20735` when this ran. For context, the whole-tree diff over the same range:

```
$ git diff --stat 4a11fd8 HEAD
 docs/PROGRESS.md                          | 905 +++++++++++++++---------------
 experiments/pifa/configs/smoke-late.yaml  |  22 +
 experiments/pifa/configs/smoke-stall.yaml |  23 +
 src/vigil/pifa/kafka_topics.py            |  38 +-
 tests/test_pifa_pipeline_run.py           |  81 +++
 5 files changed, 630 insertions(+), 439 deletions(-)
```

`kafka_topics.py` is Stage-1 code (topic setup); Stage 2 does not import it.

---

## 1. Task 1: what the aggregate z-score scores

### VERIFIED

- **Statistic.** `AggregateZScore` passes the fired window to the live `RollingZScoreDetector`
  ([detectors.py:44-62](../src/vigil/pifa/scoring/detectors.py#L44-L62)), which scores
  `max(mean_z, dispersion_z)` ([zscore.py:158-168](../src/vigil/detectors/zscore.py#L158-L168)):
  - `mean_z = |mean(window) - mu| / sigma * sqrt(n)`
  - `dispersion_z = |s_w / sigma - 1| * sqrt(n / 2)`, with `s_w` the window's sample SD (n - 1)
  - `n = window.count = len(values)` ([windows.py:44-45](../src/vigil/windows.py#L44-L45))

  Windows with fewer than 8 points are neither scored nor folded
  ([detectors.py:55, 61](../src/vigil/pifa/scoring/detectors.py#L55)). The Flink job uses the
  same formula ([scoring_job.py:176-189](../flink/scoring_job.py#L176-L189)); committed parity
  is 7.1e-15 (`experiments/pifa/results/phase6/scorer-verification.json`).
- **mu and sigma** come from a per-channel exponentially decayed Welford estimate (`decay=0.995`,
  `warmup_samples=120`; [detectors.py:49-52](../src/vigil/pifa/scoring/detectors.py#L49-L52),
  [zscore.py:34-74](../src/vigil/detectors/zscore.py#L34-L74)), updated after scoring
  ([runner.py:155-159](../src/vigil/pifa/scoring/runner.py#L155-L159)). The TSB-AD training span
  sets only the alert threshold tau ([calibration.py:3-6](../src/vigil/pifa/scoring/calibration.py#L3-L6)).
- **sigma is the SD of individual points, not of window means.** `observe` folds every member
  value ([zscore.py:188-189](../src/vigil/detectors/zscore.py#L188-L189); Flink:
  [scoring_job.py:214-221](../flink/scoring_job.py#L214-L221)). Windows are 30 s sliding by 10 s
  ([scoring_job.py:641-642](../flink/scoring_job.py#L641-L642)), so each reading is folded once
  per window containing it. Measured on `runs/pilot/reference-3e2101c01b-r0`, series
  `003_NAB_id_3_WebService_tr_1362_1st_1462`:
  ```
  fired windows 599 | distinct readings in windows 5990 | values folded into reference (windows with n>=8): 17940 | ratio 2.995
  ```
- **A duplicate counts twice.** The job appends every arriving record to its buffer without a
  sequence check ([scoring_job.py:223-226](../flink/scoring_job.py#L223-L226)); window members
  are every buffered entry in span ([scoring_job.py:379-380](../flink/scoring_job.py#L379-L380));
  they become `FiredWindow.values` ([runner.py:75-90](../src/vigil/pifa/scoring/runner.py#L75-L90)).
  A duplicate therefore enters n, the mean, `s_w`, the `sqrt(n)` factor, and (under `none`) the
  reference. Pilot data:
  ```
  reference-3e2101c01b-r0  len(values) max 30 | windows with a repeated event time: 0 of 5282
  u10-dup5-eo-r0           len(values) max 37 | windows with a repeated event time: 3921 of 5283 | total repeated members: 6978
  ```
  Under CAAS the update uses de-duplicated members
  ([caas/scoring.py:28-34](../src/vigil/caas/scoring.py#L28-L34)); the scored window still
  carries the repeats.
- **A missing point shrinks N.** On `runs/smoke-dup5-late5-r0` (5 % late, `drop`):
  ```
  stream dispositions: {'in': 8580, 'partial': 325, 'dropped': 19}
  interior windows 830 | with fewer than 30 distinct readings: 237
  ```

### DERIVED

- Effective reference memory: 1 / (1 - 0.995) = 200 updates, about 67 readings at three folds each.

### UNVERIFIED

- That the 10- and 20-point windows in pilot references are series-start edge windows (inferred
  from counts: 10 of each across 10 series).

---

## 2. Task 2: the CAAS threshold against the duplicate/missing inflation theory

### VERIFIED: the formula as coded, defaults plugged in

From [caas/alerts.py:61-75](../src/vigil/caas/alerts.py#L61-L75) and
[caas/config.py:15-33](../src/vigil/caas/config.py#L15-L33) (kappa 1.0, w_missing 1.0,
w_duplicate 1.0, w_late 0.5, adaptive on):

```
u       = 1.0 * max(0, 1 - completeness)
        + 1.0 * duplicate_suspects / max(observed, 1)
        + 0.5 * late_in_span       / max(expected, 1)
tau_eff = tau * (1 + 1.0 * u)            (tau when adaptive is off)
fires when score >= tau_eff              (alerts.py:114-116)
```

The inputs come from the reader-side windows
([mitigations.py:246-250](../src/vigil/pifa/mitigations.py#L246-L250)) and
`PipelineStateTracker.on_window` ([signals.py:187-203](../src/vigil/pifa/signals.py#L187-L203)):
`observed = len(set(w.ts))` (distinct event times), `expected = max(expected_in_span, observed)`,
`completeness = observed / expected`, `duplicate_suspects = (len(w.ts) - observed) + redelivered`.
Every re-delivered identity is also recorded in `redelivered_ts`
([signals.py:142-143](../src/vigil/pifa/signals.py#L142-L143)), so a copy that shares a window
with its original is counted by both terms of L203.

Hand-built check against the real tracker and `uncertainty()` (`python -c`, nothing written):

```
clean, 30 of 30                        members=30 observed=30 expected=30 completeness=1.0000 dup_suspects=0 late=0 | u=0.0000 tau_eff/tau=1.0000
1 duplicate (copy of seq 5) in window  members=31 observed=30 expected=30 completeness=1.0000 dup_suspects=2 late=0 | u=0.0667 tau_eff/tau=1.0667
2 duplicates in window                 members=32 observed=30 expected=30 completeness=1.0000 dup_suspects=4 late=0 | u=0.1333 tau_eff/tau=1.1333
2 missing (seq 10, 11 never sent)      members=28 observed=28 expected=30 completeness=0.9333 dup_suspects=0 late=0 | u=0.0667 tau_eff/tau=1.0667
2 late, flagged behind_watermark       members=30 observed=30 expected=30 completeness=1.0000 dup_suspects=0 late=2 | u=0.0333 tau_eff/tau=1.0333
```

| Fault | Theory (SD factor) | Code: tau multiplier | Coefficient | Denominator |
|---|---|---|---|---|
| Missing | 1 + m/2 | 1 + m / N_expected | 1.0 | expected |
| Duplicate, copy and original in one window | 1 + x/2 | 1 + 2d / N_distinct | 2.0 (1.0 per suspect, 2 suspects per copy) | d / N_distinct, not d / (N + d) |
| Duplicate, copy only via `redelivered` | 1 + x/2 | 1 + d / N_distinct | 1.0 | N_distinct |
| Late (flagged, not a duplicate) | (no theory term given) | 1 + 0.5 * late / expected | 0.5 | expected |

### DERIVED (iid points, mu and sigma known)

- Duplicates: N distinct points, d delivered twice, both in the window. Normalising by
  sqrt(N_distinct): Var = (1 + 3x) / (1 + x)^2, SD factor about 1 + x/2, matching the theory, so
  the theory's N is the distinct count. The code normalises by sqrt(n) with n = N + d
  ([zscore.py:158-160](../src/vigil/detectors/zscore.py#L158-L160)): Var = (1 + 3x) / (1 + x),
  SD factor about 1 + x.
- Missing: 1 + m/2 arises only when normalising by sqrt(N_expected). The code normalises by
  sqrt(n_observed); under iid missing-at-random the null SD of mean_z is 1.

### SIMULATED

```
SIMULATED  iid N(0,1), mu=0 sigma=1 known, N=30 distinct, 10000 trials each, seed 20261103; SE of an SD estimate ~ 0.0071
(a) 5% duplicates: mean d per window = 1.517
    SD(mean_z), sqrt(n = N+d delivered) : 1.0424
    SD(mean_z), sqrt(N_distinct = 30)   : 1.0163
(b) 5% missing at random: mean missing per window = 1.490
    SD(mean_z), sqrt(n = observed)      : 0.9996
    SD(mean_z), sqrt(N_distinct = observed): 0.9996   (identical to the row above: no duplicates, so distinct = observed)
    SD(mean_z), sqrt(N_expected = 30)   : 1.0265   (extra column, not requested)
closed form at exactly x = d/N = 0.05 (DERIVED): sqrt((1+3x)/(1+x)) = 1.0465 | sqrt(1+3x)/(1+x) = 1.0213 | missing, sqrt(N/n) at m=0.05: 1.026
```

Scope of the simulation: mean_z only (not dispersion_z, not their max); mu and sigma known
(the real reference is rolling and also absorbs duplicates); duplicates placed independently
with both copies in the window; iid points.

### UNVERIFIED

- The inflation theory is not written down in the repository (searched `docs/`,
  `experiments/pifa/*.md`, `src/vigil/pifa/analytic.py`, `src/vigil/caas/`); the N it assumes is
  inferred from the algebra above.
- Whether the double count of an in-window duplicate (signals.py L203) is intended.

---

## 3. Task 3: late and stall faults through the pipeline

Configs (committed in `f26779b`): [smoke-late.yaml](../experiments/pifa/configs/smoke-late.yaml)
and [smoke-stall.yaml](../experiments/pifa/configs/smoke-stall.yaml). Both use
`003_NAB_id_3_WebService_tr_1362_1st_1462` and `004_NAB_id_4_Facility_tr_1007_1st_1437`
(the first two of the 48 Tuning series), 3000 points, `at_least_once`, `drop`, speedup 20, and
share one clean reference, `reference-c2547bbbd7-r0`.

Commands: `run_stage1.py experiments/pifa/configs/smoke-late.yaml`, then
`run_stage1.py experiments/pifa/configs/smoke-stall.yaml`; logs were kept in the session
scratchpad, outside the repository.

### VERIFIED: Stage-1 outputs (`run_meta.json`, `pipeline_run.json`, `stream.parquet`)

| Run | Commit, tree | Sent / delivered | in / partial / dropped | Fired windows | windows_incomplete | Notes |
|---|---|---|---|---|---|---|
| reference-c2547bbbd7-r0 | `f26779b`, clean | 6000 / 6000 | 6000 / 0 / 0 | 598 | 0 | deleted topics left by an earlier attempt |
| smoke-late-r0 | `6a20735`, clean | 6000 / 6000 | 5861 / 120 / 19 | 598 | 171 | deleted topics left by an earlier attempt |
| smoke-stall-r0 | `6a20735`, clean | 6000 / 6000 | 5758 / 100 / 142 | 577 | 0 | none |

All three: 0 restores, 0 malformed observations, 0 duplicate score windows, 192 s or more of
wall time each. smoke-late: 300 late faults injected; all 166 of its short interior windows have
signal completeness < 1. smoke-stall: 300 readings held in 5 episodes of 60 (section 4).

### VERIFIED: scoring (z-score, CPU, `experiments/pifa/score.py --out experiments/pifa/scores/smoke`)

All nine units exited 0, 2 of 2 series scored each, markers record commit `6a20735` and
device `cpu`. Wall times are from repeating the identical scoring into the session scratchpad
(file mtimes on this drive have 2 s resolution); each includes about 0.32 s of interpreter start.

| Run | none | reader-windows | caas |
|---|---|---|---|
| reference | 598 units, 0.93 s | 598, 0.95 s | 1190 (598 fire, 592 expire), 0.99 s |
| smoke-late | 598, 0.89 s | 598, 0.93 s | 1367 (598 fire, 177 revision, 592 expire), 0.97 s |
| smoke-stall | 577, 0.89 s | 587, 0.94 s | 1614 (598 fire, 424 revision, 592 expire), 1.02 s |

Versions with a NaN score (thin or cold), `expire` rows excluded: reference 10 / 10 / 10;
late 12 / 12 / 16; stall 10 / 15 / 105 (none / reader-windows / caas).

### VERIFIED: CAAS u, split into its terms (from the caas score files)

The three terms sum to the code's `uncertainty()` exactly (max difference 0.0 on every run).
tau_eff > tau is equivalent to u > 0 with kappa = 1 and adaptive on.

First firings only:

| Run | u_missing nonzero (mean / max) | u_duplicate | u_late nonzero (mean / max) | tau_eff > tau | max tau_eff/tau |
|---|---|---|---|---|---|
| reference | 0 / 598 | 0 | 0 / 598 | 0 / 598 | 1.000 |
| smoke-late | 168 / 598 (0.011 / 0.100) | 0 | 387 / 598 (0.016 / 0.067) | 446 / 598 | 1.133 |
| smoke-stall | 11 / 598 (0.001 / 0.125) | 0 | 41 / 598 (0.017 / 0.500) | 41 / 598 | 1.500 |

All scored versions (fire and revision):

| Run | Versions | u_missing nonzero | u_late nonzero | tau_eff > tau |
|---|---|---|---|---|
| smoke-late | 775 | 193 | 564 | 623 |
| smoke-stall | 1022 | 11 | 465 | 465 |

---

## 4. Stall blind spot

### VERIFIED

- **5 of 565 interior windows are short, and all 5 report completeness 1.0.** Ground truth
  (distinct event times < 30) against the live signal, `runs/smoke-stall-r0/windows.parquet`:
  ```
  smoke-stall-r0  interior windows 565 | with <30 distinct readings (ground truth) 5 | of those, signal completeness<1: 0
  (distinct, expected, completeness): [(27, 27, 1.0), (21, 21, 1.0), (24, 24, 1.0), (24, 24, 1.0), (22, 22, 1.0)]
  ```
  For comparison, smoke-late: 166 short interior windows, 166 with completeness < 1.
- **Episode `stall-0001`** on `003_NAB_id_3`, offsets relative to the first held reading:
  ```
  window [start, end) rel s   fired?  distinct  expected  completeness
              [ -44,  -14)      yes        30        30           1.0
              [ -34,   -4)      yes        30        30           1.0
              [ -24,    6)      yes        24        24           1.0
              [ -14,   16)      NO          -         -             -
              [  -4,   26)      NO          -         -             -
              [   6,   36)      NO          -         -             -
              [  16,   46)      NO          -         -             -
              [  26,   56)      yes        30        30           1.0
              [  36,   66)      yes        30        30           1.0
  dispositions of the 60 held readings: {'dropped': 26, 'partial': 20, 'in': 14}
  ```
  Four windows never fired; 26 of the 60 held readings were dropped as late. Run-wide: 577
  fired windows against the reference's 598, and 142 readings dropped.
- **Why the short windows read complete.** `expected_in_span` counts the sequence numbers seen
  with an event time in the span, plus skipped sequence numbers bracketed by two seen neighbours
  ([signals.py:164-183](../src/vigil/pifa/signals.py#L164-L183)). A gap with no later sequence
  number seen yet adds nothing. A source stall holds every later reading of that source, so at
  the window's arrival nothing brackets the gap. The data agrees for all five short windows:
  ```
  short window [start,end)          distinct exp  compl | held seqs from | max seq seen by reader before window arrived | any seq >= first held seen before?
  004_NAB_id_4_F [9100000, 9130000)      27   27  1.00 | 568 | 567 | False
  004_NAB_id_4_F [9960000, 9990000)      21   21  1.00 | 1422 | 1421 | False
  003_NAB_id_3_W [9900000, 9930000)      24   24  1.00 | 1365 | 1364 | False
  003_NAB_id_3_W [40000, 70000)      24   24  1.00 | 1505 | 1504 | False
  003_NAB_id_3_W [840000, 870000)      22   22  1.00 | 2303 | 2302 | False
  ```
- A window that never fired has no row in `windows.parquet`, so `windows_incomplete`
  ([stage1.py:197](../src/vigil/pifa/stage1.py#L197)) cannot count it.

### UNVERIFIED

- Why the four `stall-0001` windows never fired. Their absence is verified; the cause (no
  reading of that channel joined them before the watermark closed them, the job firing windows
  only from timers that arriving readings register, [scoring_job.py:223-235](../flink/scoring_job.py#L223-L235))
  is read from the code and not traced in the data.

---

## 5. u_late at its cap on the stall run

### VERIFIED

From `scores/smoke/smoke-stall-r0/zscore/caas-*`, 1022 scored versions:

```
versions 1022 | u_late == 0.5 (cap): 330 {'fire': 11, 'revision': 319} | 0 < u_late < 0.5: 135 {'fire': 30, 'revision': 105}
  cap versions: late_in_span == expected for all: True | expected range 1 - 30 | completeness all 1.0: True
  cap versions with NaN score: 77
  cap versions whose span overlaps a stall episode: 330 of 330 | mid versions overlapping: 135 of 135
```

- 330 versions sit at the cap, so tau_eff = 1.5 * tau for them; 253 of the 330 carry a score.
- 465 versions have u_late > 0 (the 330 plus 135 below the cap). The figure 465 is the nonzero
  count, not the count at the cap.
- Every version with u_late > 0 overlaps a stall episode (ground truth used for evaluation only).
- On every capped version, u_missing is 0 (completeness 1.0).

---

## 6. Task 4: split counts for the pilot's selection rule

Rule, from [pilot.yaml:5-8](../experiments/pifa/configs/pilot.yaml#L5-L8) and ADR-074: first
labelled anomaly at or after the training span (`tr_<n>` from the name, span `[0, tr)`) and
before the 6000-point cut, positions from the labels. Splits from `split_members()`
([datasets.py:46-52, 190-205](../src/vigil/pifa/datasets.py#L46-L52)); family from the name
parser.

### VERIFIED

- Rule check: Tuning gives exactly 10 families with at least one qualifying series, and all 10
  pilot series qualify. No series has its first anomaly exactly at `tr`, so `>` and `>=` give
  the same counts. No series in any split lacks an anomaly.
- Split sizes: Tuning 48, Eva 350, Eva-Full 822; Tuning and Eva-Full do not overlap; Eva is a
  subset of Eva-Full; every listed series exists locally.

| Split | Series | Pass | First in training span | First past cut | Families | Families with >= 1 pass |
|---|---|---|---|---|---|---|
| Tuning | 48 | 24 | 7 | 17 | 19 | 10 |
| Eva | 350 | 159 | 35 | 156 | 23 | 14 |
| Eva-Full | 822 | 332 | 170 | 320 | 23 | 14 |

Per family (n / pass):

| Family | Tuning | Eva | Eva-Full |
|---|---|---|---|
| CATSv2 | - | 1 / 0 | 1 / 0 |
| Daphnet | - | 1 / 0 | 1 / 0 |
| Exathlon | 2 / 0 | 30 / 0 | 30 / 0 |
| IOPS | 2 / 1 | 15 / 9 | 15 / 9 |
| LTDB | 1 / 0 | 8 / 4 | 8 / 4 |
| MGAB | 1 / 0 | 8 / 0 | 8 / 0 |
| MITDB | 1 / 0 | 7 / 0 | 7 / 0 |
| MSL | 2 / 2 | 7 / 7 | 7 / 7 |
| NAB | 5 / 5 | 23 / 20 | 23 / 20 |
| NEK | 1 / 0 | 8 / 5 | 8 / 5 |
| OPPORTUNITY | 2 / 2 | 27 / 23 | 27 / 23 |
| Power | - | 1 / 0 | 1 / 0 |
| SED | 1 / 1 | 2 / 2 | 2 / 2 |
| SMAP | 2 / 2 | 17 / 17 | 17 / 17 |
| SMD | 5 / 0 | 33 / 1 | 33 / 1 |
| SVDB | 2 / 0 | 18 / 1 | 18 / 1 |
| SWaT | - | 1 / 0 | 1 / 0 |
| Stock | 2 / 0 | 8 / 0 | 18 / 0 |
| TAO | 1 / 0 | 2 / 0 | 2 / 0 |
| TODS | 2 / 1 | 13 / 1 | 13 / 1 |
| UCR | 6 / 3 | 70 / 27 | 222 / 50 |
| WSD | 5 / 3 | 20 / 12 | 106 / 59 |
| YAHOO | 5 / 4 | 30 / 30 | 254 / 133 |

Exclusion reasons per family (in training span / past the cut) are in the command output this
table was copied from. In every split, Exathlon, MGAB and MITDB fail only on the cut, and Stock
and TAO only on the training span.

---

## 7. Known failure modes

### Pre-run topic probe refused while partition leaders settle

- **Where:** at `34c5f33`, `recreate_topics` waited until the new topics were listed
  (`src/vigil/pifa/kafka_topics.py` L66-69 at that commit) and then read every partition's end
  offset at once (L70-71). A `NOT_LEADER_FOR_PARTITION` there was raised uncaught. The post-run probes already
  retried a transient broker loss (`_with_retry`, [pipeline_run.py:60-66](../src/vigil/pifa/pipeline_run.py#L60-L66)).
- **Evidence, 2026-11-03 (UTC):**
  - 01:31:56.843 broker started (`Kafka Server started`).
  - 01:32:42 `reference-c2547bbbd7-r0` failed: its partition logs were created 01:32:42.218 to
    .272 and the process exited at 01:32:42 (46 s after broker start).
  - 01:43:57 the same reference passed through the probe.
  - 01:47:31 `smoke-late-r0` failed: partition logs created 01:47:30.855 to .970, exit at 01:47:31
    (about 15.5 min after broker start).
  - Two failures in three attempts, each within about 1 s of partition creation. The broker log
    had no WARN or ERROR lines in the 10 minutes before the second failure was inspected (about
    01:38 to 01:48); the first failure's minute was searched only for lines naming its topics,
    all INFO.
  ```
  cimpl.KafkaException: KafkaError{code=NOT_LEADER_FOR_PARTITION,val=6,str="Failed to get watermark offsets: Broker: Not leader for partition"}
  ```
- **The pilot never exercised this path.** `recreate_topics` was introduced in `0b21e10`
  (2026-10-12 18:57 -0700), after every pilot pipeline run (made at `4c996f5`); the ten crash
  runs are derived and do not touch Kafka. Of every `run_meta.json` under `runs/`, the only
  non-derived run made at or after `0b21e10` before the fix was today's reference.
- **Fix, `6a20735`:** `_settled_end_offsets`
  ([kafka_topics.py:86-108](../src/vigil/pifa/kafka_topics.py#L86-L108)) retries only
  `NOT_LEADER_FOR_PARTITION` and `UNKNOWN_TOPIC_OR_PART`, backoff 0.1 s doubling to 2 s, inside
  the creation deadline (15 s); past it, `RunTopicsError` naming the topic and the error. Any
  other `KafkaError` raises; a non-empty topic still raises `not empty`
  ([kafka_topics.py:72-78](../src/vigil/pifa/kafka_topics.py#L72-L78)).
- **Tests:** five new cases in [test_pifa_pipeline_run.py:307-359](../tests/test_pifa_pipeline_run.py#L307-L359).
  Against the pre-fix module (loaded in memory): `FFF.F`, the passing one being the check that
  other errors are not retried. Full suite with the stack up, after the fix:
  `1026 passed, 2 warnings in 725.87s (0:12:05)`.
- After the fix, smoke-late and smoke-stall passed.

### UNVERIFIED

- The cause (a listed topic whose partition leaders are not yet known to the client) is
  inferred from the timestamps; it was not reproduced.
- Retries are not logged, so whether today's two passing runs retried is unknown.

---

## 8. Open design questions (listed only; nothing implemented)

1. **Task 2 coefficient mismatches.** An in-window duplicate contributes 2d / N_distinct to u
   (coefficient 2.0) while the theory's factor is 1 + x/2 and the code's sqrt(n) scaling gives
   about 1 + x. The missing term raises tau by m while, under sqrt(n_observed), missing-at-random
   points add no null inflation to mean_z (simulated SD 0.9996).
2. **Stall blind spot.** A window cut short by a source stall reports completeness 1.0, because
   `expected` needs a later sequence number that a stalled source has not yet sent; windows
   inside the stall never fire and are not counted.
3. **Candidate CAAS v2 components**, each behind its own switch:
   - (A) a cadence-based expected count for a window (from the channel's sampling interval
     rather than from sequence numbers already seen);
   - (C) a late penalty applied only while the window is incomplete.
4. **Stall-duration sweep**, and the relation between the CAAS revision horizon and stall
   length. Facts: `horizon_ms` defaults to 30000 ([caas/config.py:20](../src/vigil/caas/config.py#L20));
   the smoke stall held readings 60000 ms; the window is 30000 ms, sliding by 10000 ms.

---

## 9. Everything unverified, in one place

- The 10- and 20-point pilot windows are series-start edges (section 1).
- The N the inflation theory assumes; the theory is not in the repository (section 2).
- Whether the in-window duplicate double count is intended (section 2).
- Why the four `stall-0001` windows never fired, beyond their absence (section 4).
- The cause of the pre-run probe failure, and whether today's passing runs retried (section 7).

Not kept in the repository: the Stage-1 and scoring logs (session scratchpad); run directories
and scores are under the git-ignored `experiments/pifa/runs/` and `experiments/pifa/scores/`.
