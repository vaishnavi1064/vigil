# PIFA experiments: design, conditions and threats to validity

> **Status: design document. No results yet.** Every results section below says "not yet
> run" until a run produces its numbers. Built reality (what exists and was verified) and
> design targets (what will be run) are kept apart: the first is in section 2, the second
> everywhere else. Living document; completed in PIFA Phase 13.

Working title: *When the Pipeline Lies: Stream-Processing Faults as a Source of
Anomaly-Detection Error, and Completeness-Aware Scoring to Fix It.* The title states a
hypothesis. The pilot exists to find out whether the effect is real before the full matrix is
spent on it, and a null pilot result is a result.

---

## 1. Research questions

- **RQ1.** How do stream-processing faults -- duplicates, late and out-of-order readings,
  incomplete windows -- change detector errors: false alarms, missed anomalies, flapping?
- **RQ2.** Which detectors are most affected (z-score vs foundation models), and at which
  input level (raw points, window aggregates, sequence context)?
- **RQ3.** Do standard fixes -- ID dedup (perfect, TTL-bounded, content-hash), allowed
  lateness, a fixed evaluation delay, a binary reconciliation gate -- remove these errors, and
  at what cost in detection delay and recall?
- **RQ4.** Does completeness-aware anomaly scoring (CAAS) beat those fixes on the
  accuracy-versus-delay trade-off, across detectors and datasets?

## 2. What exists and has been verified (PIFA Phases 1-2)

| Piece | Verified how | Where |
|---|---|---|
| Delivery modes `exactly_once` / `at_least_once` | TaskManager SIGKILL between checkpoints: 0 vs 8 duplicate deliveries on the same 176 windows | ADR-054, `results/delivery-crash.json` |
| Producer-side injectors at exact rates | unit tests for rate, seed determinism, ground truth; 15,120 sends through the real job, every one observed | ADR-056 |
| Per-reading observation of the detector's input | live downstream reader, mode-specific isolation | ADR-057 |
| Late-data policies `drop` (default), `rescore`, `buffer` | the job's own code under an emulated timer service; cluster runs | ADR-059, ADR-061 |
| Time-scaled replay | watermark lag 8.0 s at 20x scaled vs 7.0 s at 1x live | ADR-058, `results/watermark-calibration.json` |
| Recorded crash traces at 1x | at-least-once 77.7 s outage + 3.0 s replayed; exactly-once 93.2 s, none | ADR-057, `traces/` |

Nothing above is a detection result. Phase 2 ran on an unlabelled AR(1) fleet (G-22).

## 3. Pipeline configurations

| Axis | Values | Note |
|---|---|---|
| Delivery mode | `exactly_once`, `at_least_once` | At-least-once only matters with a crash |
| Late policy | `rescore`, `drop`, `buffer` | `drop` is the platform default (ADR-061); `rescore` is the original behaviour; `buffer` emits flagged revisions within 30 s of allowed lateness |
| Replay speed | 20x time-scaled (default); 1x for the equivalence check and for traces | ADR-058 |

What each late policy is measured for (B-10): duplicates and their effect under `rescore`;
revisions under `buffer`; **missed anomalies caused by dropped readings under `drop`**.

## 4. Fault types

| Fault | Source | Rate meaning |
|---|---|---|
| Duplicate (controlled re-send) | producer-side injector | exact fraction of readings |
| Duplicate (natural crash replay) | the pipeline itself under `at_least_once` + TaskManager kills | kills at configured offsets; a stress condition at speed > 1 (ADR-058) |
| Late / out-of-order | producer-side, delay drawn from fixed/uniform/exponential/lognormal/Pareto | exact fraction of readings |
| Stall (incomplete windows) | producer-side, source or partition scope | fraction of each unit's span |
| Per-source lag | producer-side | fraction of sources, at least one |
| **Upstream stage crash** | recorded trace replayed at the producer | crashes per hour of event time (ADR-060, B-13) |
| **Pipeline crash** | recorded trace applied to a clean run's reader-side arrivals | crashes per hour of event time (ADR-066) |

Rates: 0, 1, 5, 10, 20 %.

## 5. Matrix

Matrices are YAML files expanded by `vigil.pifa.matrix` and run by `run_matrix.py` (ADR-074).

**The pilot** (`configs/pilot.yaml`) runs first. Ten TSB-AD-U Tuning series, one per source
family, chosen by a rule (first labelled anomaly after the training span and inside the
6,000-point cut; exactly ten families qualify). Six conditions at 20x under `drop`, 5 repeats
each: `clean-eo` (the floor: configured exactly like the reference), `clean-alo`, `dup5-eo`,
`dup5-alo` (5 % producer re-sends, 0-20 s later), and `crash-eo` / `crash-alo` (this
pipeline's recorded crash, 2 per hour, ADR-066). Detectors: z-score at the aggregate and raw
levels, Chronos-Bolt-tiny at the sequence level. Mitigations: none, the three dedups (B-8),
the gate, CAAS with its defaults, and the reader-side windower alone as their control.

**What counts as "the effect is real"**, fixed before the pilot ran: a fault condition's
effect is real if, under mitigation `none` and for at least one detector, its pipeline-induced
errors exceed the floor's with a Holm-adjusted p below 0.05 in the floor comparison
(`METRICS.md` section 9) and a bootstrap interval for the excess that excludes zero. Every
condition is reported whichever way it falls. With ten series the smallest attainable
sign-flip p is 2/1024, so the test can reach the bar, but its power is low: a pilot that does
not reach it says "not detected at this size", not "no effect".

**The full matrix** is written after the pilot is reviewed (B-9 checkpoint 3).

Decided already:

- **Pilot conditions get 5 repeats each** (B-11). Their between-repeat variance is reported
  before N is fixed for the full runs, because two runs of one schedule do not produce
  identical dispositions (G-21) and an unreplicated difference cannot be read as an effect.
- Thresholds are calibrated on the clean reference run only, never on faulted data.

## 6. Threats to validity

1. **Laptop-scale pipeline.** One broker at replication factor 1, one TaskManager, parallelism
   2, a Docker VM of 8.1 GB. Faults that depend on cluster behaviour -- leader election, ISR
   shrink, multi-TaskManager failover -- are not exercised (G-4).
2. **One pipeline implementation.** Every result is about this Flink job. The re-score defect
   (ADR-059) is a reminder that pipeline-specific behaviour can dominate; a second engine
   would be needed to claim generality, and is not planned.
3. **Synthetic versus real faults.** Parametric injectors are controlled but synthetic. The
   realism check is a set of crash traces recorded from real TaskManager kills -- at 8
   readings/s on 8 channels, so their catch-up of ~0 s is specific to that load (G-22).
   Producer-side injection cannot reproduce faults whose cause is inside the pipeline (a record
   overtaking a checkpoint barrier); only real crashes can.
4. **Time-scaled replay stands in for real time.** Runs replay at 20x with the job's
   processing-time constants divided by 20 (ADR-058). The calibration says the watermark then
   behaves as it does live (8.0 s against 7.0 s), but that is an argument, not a test.
   **The test, run with the pilot (B-12): a 1x vs 20x equivalence check on a pilot subset.**
   Protocol, fixed before it runs:
   - subset: 3 pilot series, the first 1,800 points of each (30 minutes of event time at 1 s),
     replayed together;
   - conditions: duplicates 5 % and late 5 %, each under `exactly_once` and `drop`;
   - each condition at 1x (live settings) and at 20x time-scaled, 5 repeats each -- about five
     hours of wall clock for the 1x half;
   - compared per condition: the per-reading disposition fractions, the alerts per series from
     the z-score detector, and the pipeline-state signals (completeness ratio, late count,
     watermark lag);
   - **equivalent** only if, for every compared quantity, the 1x-vs-20x difference in means
     lies within a margin of two between-repeat standard deviations at 1x (or one percentage
     point for a fraction, whichever is larger), tested with two one-sided tests at alpha 0.05.
     The margin rule is fixed here so the outcome cannot pick it.
   - details fixed with `configs/equivalence.yaml`, before any of its runs existed: the three
     series are the pilot series whose training span and first anomaly both lie inside 1,800
     points (exactly three); the quantities are each disposition's fraction of readings, the
     mean window completeness, the count of readings that reached the operator behind its
     watermark, the mean watermark lag, and **per series** the count of z-score alert
     incidents (ADR-073's merge); alert thresholds for **both** speeds come from one clean 1x
     reference (first repeat), so a difference in alerts is the stream's and not the
     calibration's; the test is Welch's, and a quantity with no spread at either speed is
     equivalent exactly when its difference lies within the margin.
   - **Amendment, 2026-11-09 (architect), after the 22 duplicate and late runs at `55c6747`
     and before any B-12 scoring, calibration or analysis:**
     (a) a third condition, **stall10**: 60 s source stalls over 10 % of the sources' span,
     exactly as in `full.yaml`, at 1x and 20x, 5 repeats each, under `exactly_once` and
     `drop`. Stalls are the matrix's fault most entangled with processing time (the idle
     timeout is 30 s live and 1.5 s at 20x), and without it the check left them resting on
     ADR-058's argument. The 22 runs are reused unchanged; the stall runs are made at the
     amendment's commit, against the same two references.
     (b) **margin floors**: a count (`late_count`, alerts per series) is floored at 1 and
     `completeness_mean`, a mean ratio, at one percentage point as for a fraction; the mean
     watermark lag keeps two 1x standard deviations with no floor. Without (b), a count with
     no spread at 1x had a margin of 0, and one alert of scheduling noise at 20x failed it.
   - **Result at `fe116fe`: 20x is not equivalent to 1x.** The watermark lag fails under all
     three conditions and `late_count` under late5 and stall10; alerts, disposition fractions
     and completeness pass. Diagnosis (docs/PROGRESS.md): a fixed wall-clock overhead of about
     8-14 ms at PyFlink's bundle ends makes the watermark wait an extra bundle more often at
     20x; it is not a constant left unscaled.
   - **Second amendment, 2026-11-09 (architect), before any 5x run exists:**
     (c) **5x**: dup5, late5 and stall10 at 5x, 5 repeats each, with a 5x clean reference
     (first repeat); the same quantities, margins (`837dc37`), test and alpha, against the
     existing 1x runs, reused unchanged, with thresholds from the 1x reference. The 5x runs
     are made after `c4e8108`, which divides the replay producer's linger by the speed
     (ADR-058 amendment; 20 ms at 1x is unchanged, so the 1x runs stand).
     (d) **The rule, fixed now:** if 5x is equivalent to 1x on every compared quantity under
     all three conditions, the Eva matrix runs at 5x; otherwise it runs at 20x and is reported
     as a separate, labelled time-scaled configuration (the second branch below). No other
     speed is tried.
   - **Host memory during the 5x runs, recorded 2026-11-11 (architect's decision), a threat
     this check carries into its result:** the 1x and 20x runs were made with 3.1-3.6 GB of host
     memory available; the 5x runs were made with roughly 1.2-1.8 GB, because Docker's VM grows
     to about 7 GB to serve a job on a 16 GB host whose desktop baseline is about 7.8 GB. The
     architect lowered the run-time floor from 2 GB to 1 GB to let the 5x arm run at all,
     knowing the alternative was not running it. **The two arms of the comparison therefore did
     not execute under the same host conditions, and the quantity most exposed is the mean
     watermark lag** -- the one that already failed at 20x -- since memory pressure perturbs
     scheduling and so bundle timing. A 5x failure on watermark lag cannot be cleanly attributed
     between replay speed and host memory, and must be reported with that ambiguity rather than
     as evidence about speed alone; a 5x pass on it is the stronger reading, since the pressure
     would push the lag up, not down. Rejected alternatives: capping the Docker VM (it changes a
     recorded property of the environment, EXPERIMENTS.md section 6 item 1, between the arms)
     and deferring Stage 1 to a host with the memory.
   If the check fails, the full matrix runs at the slowest speed that passes, or the paper
   reports 20x results as a separate, labelled configuration.
5. **Run-to-run variability.** The pipeline's scheduling is real, so repeated runs differ.
   Handled by repeats (B-11) and by reporting variance before choosing N.
6. **Threshold calibration.** Thresholds are fitted on the clean reference only, so a
   detector's operating point is set by data it would see in production with no faults; a
   faulted run cannot move its own threshold.
7. **Event time from index.** Benchmark series carry no real timestamps; event time is the
   point index times a configured interval. Fault magnitudes in milliseconds are therefore
   relative to that interval, and every run records it.
8. **Labels.** TSB-AD labels are the benchmark curators'. They are evaluation-only and never
   enter the stream; their own errors are inherited.
9. **The job-code harness is not Flink.** `tests/flink_job_harness.py` proves the job's logic
   under emulated timer semantics; timing claims come only from cluster runs.

## 7. Metrics

Defined in `METRICS.md` (PIFA Phase 10): pipeline-induced false alarms and missed anomalies
against a clean reference, gate-suppressed true anomalies, flapping and retractions, time to
first and to confirmed alert, VUS-PR via TSB-AD's reference implementation (B-7), AUC-PR,
precision and recall, bootstrap confidence intervals and paired tests. Written (ADR-073); no
results computed from them yet.

## 8. Results

Not yet run.
