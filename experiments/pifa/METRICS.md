# PIFA metrics: definitions

> These are the definitions `src/vigil/pifa/alerting.py`, `metrics.py` and `analysis.py`
> implement. If the code and this file disagree, that is a defect in one of them. Fixed before
> any result was computed; a change after results exist is a new ADR, not an edit.

## 1. Alignment and thresholds

- **Time.** Every run anchors event time at its own start (`t0_ms`, ADR-065). All metrics are
  computed on **offsets** from `t0_ms`, so a faulted run and its clean reference line up.
- **Windows.** 30 s wide, sliding 10 s (the job's geometry). A point detector's unit is a reading.
- **Threshold.** Per detector and series, the 0.99 quantile of the series-level score
  (maximum over channels) on the **clean reference run over the series' training span**; no
  labels. A faulted run uses its reference's threshold (ADR-067).
- **Tolerance.** An alert "touches" a labelled anomaly `[s, e]` if it overlaps `[s - 30 s, e + 30 s]`.
- **Labels and fault ground truth** are read only here, never on the detector side.

## 2. Alerts

- **Baselines** act at once. A unit alerts when a version's score clears the threshold and the
  mitigation has not suppressed it. Each later version of the same window (a revision under
  allowed lateness) can turn it off or on again.
  - *raised* and *confirmed* are the same moment: the delivered event-time frontier when the
    first alerting version arrived (`decision_event_ms`).
  - *retracted*: alerting at some version and not at the last.
  - *version flaps*: times a window turned on again after being off.
- **CAAS** (`vigil.caas.alerts`): `provisional`, then `confirm` or `retract`; or `alert` at
  once on a complete window. *raised* is the first event's frontier; *confirmed* is the
  `alert` or `confirm` frontier, if any. A provisional alert never settled because the stream
  ended is *unsettled*.
- **Confirmed** alerts are the ones counted as alerts below; *raised* ones (including
  provisional) are used only for time to first alert.

## 3. Incidents

Confirmed alerting units of a series, merged when they overlap or are at most one slide
(10 s) apart. An operator is paged once per incident, so incidents are what is counted
(ADR-016).

## 4. Pipeline-induced errors (RQ1, RQ3, RQ4)

Faulted run against its clean reference, **same detector, same mitigation setting, same
threshold**:

- **Pipeline-induced false alarm**: a faulted-run incident that touches no labelled anomaly
  and overlaps no reference incident (within the tolerance).
- **Pipeline-induced missed anomaly**: a labelled anomaly touched by a reference incident
  and by no faulted-run incident. Split by whether any fault-touched event time lies within
  one window of the anomaly (`inside` / `outside` faults).
- **Pipeline-recovered**: touched in the faulted run and not in the reference. Reported,
  never subtracted.
- **Pipeline-induced errors** = pipeline-induced false alarms + pipeline-induced missed
  anomalies. This is the quantity the CAAS selection rule minimises (ADR-071).

## 5. Costs of a mitigation

- **Suppressed true anomalies**: a labelled anomaly not detected while some unit touching it
  cleared the threshold and was suppressed by the mitigation (the gate).
- **Anomalies lost against `none`** (`mitigation_cost.csv`): per series,
  max(0, detected under `none` − detected under the mitigation), on the same run. From
  counts, so it is a **lower bound**: a series that loses one anomaly and gains another
  nets to zero. This is where content dedup hiding a stuck-sensor anomaly appears.
- **Detection delay** (below), against the delay of `none`.

## 6. Flapping

- **Version flaps** (§2), within a window across its revisions.
- **Incident flaps**: an incident that begins within one window (30 s) of the previous
  incident's end on the same series.
- **CAAS retractions** and **unsettled** provisionals, counted separately.

## 7. Detection delay

For each labelled anomaly that is detected:

- **Time to first alert** = the earliest *raised* frontier among incidents touching it
  (provisional counts) minus the anomaly's start.
- **Time to confirmed alert** (time to a trustworthy alert) = the earliest *confirmed*
  frontier minus the anomaly's start.

Both are medians per series and means of those medians across series. A value can be
negative when an alert inside the tolerance precedes the labelled onset; it is reported as
it is.

## 8. Standard quality

- **Point scores**: each point takes the largest score over the units covering it, using each
  window's last version. Under CAAS with the adaptive threshold, a score is divided by its own
  scale factor `1 + kappa * u`, so threshold-free metrics see what CAAS compares. Points no
  unit covers take the series' lowest score.
- **AUC-PR**: point-wise (`vigil.evaluation.metrics.auc_pr`).
- **VUS-PR**: TSB-AD's own implementation, vendored unchanged (ADR-072) and checked
  identical to the original on 60 cases. Its sliding window is TSB-AD's period estimate on the
  clean reference's first channel of the series, capped at 125 for series too short to
  estimate.
- **Point precision and recall** from the points covered by confirmed incidents.
- Point-adjusted F1 is **not** reported (ADR-013).

## 9. Statistics

- **Confidence intervals**: percentile bootstrap over series, 2,000 resamples, 95 %.
- **Paired tests**: CAAS with all components on against every other setting, paired by
  series on pipeline-induced errors, each series' errors first averaged over the condition's
  repeats (the series is the unit of independence; one test per question, not per repeat). Sign-flip permutation test (10,000 permutations) on the
  mean difference, with a bootstrap interval for the difference; Holm-adjusted across each
  group's comparisons.
- **Repeats** (B-11): every aggregate's mean and standard deviation across a condition's
  repeats (`repeats.csv`). N for the full runs is chosen from these, before they run.
- **Pareto**: per condition and detector, a mitigation setting is optimal if no other
  setting has both fewer pipeline-induced errors and a shorter median time to a confirmed alert.
- **Against the floor**: a faultless condition run exactly like the faulted ones has
  "pipeline-induced" errors that are scheduling noise alone. Every other condition's errors
  are averaged over its repeats per series and set against the floor's, per detector and
  mitigation, by the same sign-flip test over series; Holm-adjusted within each (detector,
  mitigation) family (`effect.csv`). This is the test of whether a fault's effect is real.
  With a floor per late policy (ADR-083), each condition is set against the floor of its own
  late policy, and each late-policy block is its own Holm family. With `batches` (the
  throughput gate's fallback), batch-run conditions are pooled back into one, each series
  against its own batch's floor.
- **Paired families** (ADR-083): RQ4 compares default CAAS with the baselines only, never with
  CAAS variants. An ablation analysis (`--grid oneoff`) compares it only with its own level's
  variants: five for windows, seven for points.

## 10. Outputs

`per_series.csv`, `summary.csv`, `repeats.csv`, `pareto.csv`, `paired.csv`,
`mitigation_cost.csv` and, when a floor condition is named, `effect.csv`, under the analysis
output directory; figures with `--figures`.
