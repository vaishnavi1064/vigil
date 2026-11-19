# Architecture Decision Records (ADRs)
### Real-Time Anomaly Detection & Self-Remediating Agent Platform
**SDLC phase:** Design — companion to `ARCHITECTURE.md`

> One decision per record: context, decision, alternatives, consequences (including the cost
> accepted). Add a new ADR when a real tradeoff is made; never overwrite history — supersede.

---

## ADR-001 — Zero-shot time-series foundation model as the detection spine
**Status:** accepted
**Context:** The stream is unlabeled and live; a detector must work without training labels.
**Decision:** Use a zero-shot foundation-model detector (Chronos-/TimesFM-class) on windowed batches.
**Alternatives:** train-from-scratch deep model (needs labels; heavy); supervised detector (no labels available); classical only (chosen instead as the *baseline*, not the spine).
**Consequences:** no labels needed; fits the serving stack. Cost: heavier per-window inference (mitigated by batching + a small/quantized model) and foundation-model AD is contested — hence the honest benchmark (ADR-008 / NFR-8).

## ADR-002 — Condition detection on reconciliation signals (the core mechanism)
**Status:** accepted
**Context:** Detectors fire on pipeline artifacts because they see only values, not pipeline health.
**Decision:** Feed the reconciliation harness's per-window pipeline-health signal into the detector as a conditioning input; attribute anomalies overlapping a proven disturbance to the pipeline.
**Alternatives:** keep DQ/reconciliation and detection separate (the status quo — the problem); post-hoc alert suppression rules (brittle, no provenance).
**Consequences:** the novel contribution; provable false-positive reduction. Cost: the reconciliation harness becomes **load-bearing for detection**, so it must be genuinely solid (this is the intended depth).

## ADR-003 — Generalize conditioning to deploy/change markers via a pluggable interface
**Status:** accepted
**Context:** Deploys are a top real-world false-positive trigger, distinct from pipeline faults.
**Decision:** Model conditioning as a `ContextSignalSource` interface; pipeline-health and deploy-markers are two instances. New signals implement the same interface.
**Alternatives:** hard-code only the pipeline signal (less general); build a bespoke path per signal (rework).
**Consequences:** one mechanism, extensible; the v2 roadmap (maintenance windows, feature flags) plugs in without redesign. Cost: a small amount of upfront interface design.

## ADR-004 — VLM explanation on flagged windows only
**Status:** accepted
**Context:** Operators need *why* to dismiss/triage; running a VLM on every window is too costly.
**Decision:** Run the VLM only on windows already flagged (the VLM4TS screen-then-verify pattern), producing an explanation attached to the episode.
**Alternatives:** VLM on every window (blows latency/cost); no explanation (less actionable).
**Consequences:** explainability with no hot-path cost. Cost: explanation latency on the rare path (acceptable, NFR-2). **Cite VLM4TS — this pattern is prior art, not our invention.**

## ADR-005 — Apache Flink for stateful exactly-once processing
**Status:** accepted
**Context:** Need event-time, large keyed state, and exactly-once — the data-platform signal.
**Decision:** Flink (event-time, watermarks, RocksDB state, checkpointing, 2PC exactly-once).
**Alternatives:** Kafka Streams (weaker for large state / event-time); Spark Structured Streaming (micro-batch, higher latency).
**Consequences:** strong exactly-once + windowing; the skill target for the primary role. Cost: operational complexity and a steeper learning curve.

## ADR-006 — Storage split: Postgres (episodes) · ClickHouse (serving) · Iceberg (source of truth)
**Status:** accepted
**Context:** Different needs: app state, fast dashboard queries, and a durable reconciliation reference.
**Decision:** Postgres for detected episodes/app state; ClickHouse for OLAP serving; Iceberg as the durable lake and reconciliation source of truth. Raw readings never go to Postgres.
**Alternatives:** one store for everything (wrong performance/durability tradeoffs).
**Consequences:** each store fits its job; reconciliation has a durable reference. Cost: more moving parts to run.

## ADR-007 — Conditioning fails open when the health signal is unavailable
**Status:** accepted
**Context:** If conditioning suppressed flags whenever context was missing, a signal outage could hide real anomalies.
**Decision:** When a context signal is unavailable, fall back to *unconditioned* detection — raise flags normally; never silently suppress.
**Alternatives:** fail-closed (suppress on missing context) — unsafe; block detection until context returns — unavailable when most needed.
**Consequences:** missing context can never hide a real anomaly. Cost: during a health-signal outage, artifact-driven false positives are not suppressed (correct tradeoff — safety over noise).

## ADR-008 — Solve context-conditioned detection deeply; defer alert-correlation & drift to v2
**Status:** accepted
**Context:** Five validated pains exist; solving all shallowly reads junior and invites scrutiny failures.
**Decision:** v1 solves context-conditioned false-positive suppression (pipeline + deploy) deeply and proves it; alert-correlation/flooding and drift/staleness are documented v2 roadmap.
**Alternatives:** build all five (breadth-over-depth); ignore the others (looks naive).
**Consequences:** one proven mechanism + a credible roadmap. Cost: v1 does not de-duplicate alerts or self-adapt to drift (accepted; the conditioning interface makes both reachable later).

---

## ADR-009 - JSON on the wire, no schema registry
**Status:** accepted (Phase 1)
**Context:** Every stage between ingestion and detection needs one agreed record format. The obvious production answer is Avro or Protobuf behind a schema registry.
**Decision:** Compact JSON, with the encode/decode pair defined once in `vigil.readings` and covered by round-trip tests.
**Alternatives:** Avro + Confluent Schema Registry (another always-on service on a 15.6 GB laptop, plus a codegen step, for a five-field record); Protobuf (same codegen cost, far less debuggable on the console consumer); MessagePack (compact, but no better schema story than JSON).
**Consequences:** `kafka-console-consumer` output is readable, which matters constantly while debugging the correctness story, and there is no extra service to keep alive. Cost: no enforced schema, larger payloads. Mitigated by the single codec module -- a field can only change in one place -- and measured: at the 20k events/s target the format costs roughly 2 MB/s before lz4, which is nowhere near the bottleneck (the producer sustained 76,556 events/s).

## ADR-010 - The public TDengine solar-fleet MQTT feed as the live source
**Status:** accepted (Phase 1); supersedes the "live feed TBD" note in PROJECT_PLAN section 9
**Context:** The plan called for a free, public, always-on feed and left the choice open; development had been proceeding on the synthetic generator.
**Decision:** `mqtt.tdengine.com:1883`, anonymous, QoS 0. Topics `sites`, `inverters`, `strings`, `weather`, `grid`. Default working set is `inverters`; `strings` is the high-rate topic for scale tests; `#` is exploration only. Configured via `MQTT_HOST` / `MQTT_PORT` / `MQTT_TOPIC`.
**Alternatives:** a crypto-exchange trade WebSocket (high rate, but a price series has no notion of "expected", so there is no physically meaningful residual and no operational context to condition on -- it would have gutted the core contribution); public transit GTFS-RT (low rate, polling rather than streaming); staying synthetic-only (no claim that the pipeline works on genuinely unseen data).
**Consequences:** This feed has the one property the project needs and a price stream does not: it publishes *expected* alongside *actual* (`Expected_Power_MW` vs `AC_Power_MW`, `Deviation_%` per string), so detection runs on a residual with physical meaning rather than on an arbitrary threshold. It also carries real operational context -- curtailment, soiling, alarms, weather -- which is the material the conditioning layer consumes in Phase 3. Measured 2026-09-06: strings ~504 msg/s, inverters ~30 msg/s, sites/weather/grid ~3.6 msg/s each. Cost: no SLA, no history, and a rate far below the throughput target, so the synthetic generator is retained as the scale and correctness harness (ADR-014). Citizenship: one connection per process, exponential reconnect backoff to a 60 s ceiling, identifying client id, QoS 0 as published.

## ADR-011 - The edge guarantee is at-most-once, with gap detection but no backfill
**Status:** accepted (Phase 1); corrects FR-1 and PROJECT_PLAN section 5.5
**Context:** The design assumed a WebSocket edge with gap detection *and REST backfill*, giving at-least-once at the boundary. The chosen feed is MQTT QoS 0 and publishes no history API.
**Decision:** State the edge guarantee as **at-most-once** and build detection without backfill. `IngestGapWatch` learns each channel's own cadence from the median of recent inter-arrival times and reports silence beyond a multiple of it. The interior guarantee (exactly-once inside Kafka/Flink) is unaffected and is where the correctness claim lives.
**Alternatives:** QoS 1 (the public broker's session behaviour is not ours to depend on, and it still recovers nothing dropped before we connected); claiming at-least-once anyway (false); dropping the live feed to preserve the original claim (loses the unseen-data property for a guarantee that only ever covered the edge).
**Consequences:** An honest, narrower claim. Cadence must be learned per channel rather than fixed globally because the same feed carries 500 msg/s string telemetry and 3.6 msg/s site rollups -- one threshold would either miss real outages on the fast channels or cry wolf on the slow ones. Median rather than mean, so one scheduling hiccup does not move the estimate; a detected gap is excluded from the estimate, so one long stall cannot raise the threshold enough to hide every later stall. Cost: edge loss is detectable but not repairable on the live source. Mitigation: the synthetic source has perfect sequence integrity by construction, so every correctness and chaos test runs against a stream where loss is unambiguous.

## ADR-012 - Fan messages out per (entity, metric); detect on the expected-vs-actual residual
**Status:** accepted (Phase 1)
**Context:** One MQTT message describes one entity at one instant with a dozen fields. The detector consumes univariate channels. Something must decide the mapping, and which field is *the* signal.
**Decision:** One reading per (entity, metric), channel named like `SITE_001.ac_power_mw`, identical in shape to the synthetic fleet so nothing downstream knows which source it is reading. The primary detection metric is the expected-vs-actual residual, not raw output: `Expected_Power_MW - AC_Power_MW` for sites, the feed's own `Deviation_%` for strings, `PR_Local` for inverters (which publish no expected-power field), `Setpoint_MW - Active_Power_MW` for grid meters.
**Alternatives:** publish each message as one multivariate record (forces every detector to know the feed's field names; TSB-AD-M already covers the multivariate benchmark case); detect on raw `AC_Power_MW` (fires on every sunset, fleet-wide, forever).
**Consequences:** The **sunset quirk** is handled by the choice of signal rather than by a special case: generation collapses every evening on every channel at once, but the residual sits near zero at noon *and* near zero at midnight, so nightfall is not an excursion. Raw power is still published as its own channel, deliberately -- it is the control that shows what an unconditioned detector does at sunset, and that comparison is the measurement in `docs/EVALUATION.md`. Any ratio this bridge *derives* is withheld below a production floor rather than emitted as a number invented by dividing near-zero by near-zero; fields the feed itself provides are always passed through, because judging them meaningless is the detector's job, informed by the irradiance channel, not the bridge's. Cost: roughly 8x message amplification (a measured 45 s run turned 1,387 MQTT messages into 11,089 readings across 336 channels).

## ADR-013 - TSB-AD-M as the labelled benchmark; threshold-independent metrics, never point-adjusted F1
**Status:** accepted (Phase 1, consumed in Phase 5)
**Context:** The live feed is unlabelled by construction, so precision and recall cannot be computed on it. A labelled corpus is required for the honest benchmark in NFR-8 and PROJECT_PLAN section 10.
**Decision:** TSB-AD-M, the multivariate track: 200 labelled series, 2.4 GB extracted, fetched on demand by `scripts/fetch_tsb_ad.py` into a git-ignored `Datasets/` (archive sha256 `7de86ac27f30eeb48d833bb061055670e3f3de07defd995cf2bd5db10ccc9a0d`). Report point-wise AUC-PR, VUS-PR and VUS-ROC, plus precision/recall/F1 at a *matched alarm budget*. **Point-adjusted F1 is not reported at all.**
**Alternatives:** MetroPT-3 alone (a single asset with one failure mode -- too thin to generalise from); deriving labels from the solar feed's own `Status` and `Alarm_Messages` (those are another detector's opinion, so scoring against them measures agreement with an unknown algorithm, not correctness); reporting point-adjusted F1 because most papers do.
**Consequences:** Point-adjustment marks an entire ground-truth range as detected if the detector fires even once inside it, which lets a near-random scorer post a high F1. That specific inflation is the reliability problem TSB-AD was built to expose, so adopting the benchmark and then using the metric it exists to discredit would be self-defeating. Accuracy and ROC-AUC are excluded for the same family of reasons: anomalies are well under 1% of points, so both are dominated by the negative class. Cost: our numbers will look *worse* than papers that point-adjust, and are not directly comparable to them. That is the intended trade. Environment note: TSB-AD's own package targets Python 3.11; we consume only the labelled CSVs and compute the metrics ourselves, so the platform stays on 3.12 and no second interpreter is needed.

## ADR-014 - Keep the synthetic generator as the harness, with AR(1) noise
**Status:** accepted (Phase 1)
**Context:** With a live feed adopted, the synthetic generator could have been deleted.
**Decision:** Keep it behind the same `ReadingSource` interface. It is the only source that can be seeded, replayed exactly, driven at an exact rate or unpaced, and that carries ground-truth labels inline. Its noise is AR(1) with the innovation scaled by sqrt(1 - phi^2), not white.
**Alternatives:** delete it and test against the live feed (throughput capped near 250 readings/s, no reproducibility, no labels, and a chaos suite whose results depend on a third party's uptime); white noise (simpler to write).
**Consequences:** Throughput, chaos and exactly-once tests are reproducible and independent of anyone else's availability. The AR(1) choice is deliberate methodology: independent samples keep a rolling standard deviation well behaved, so almost any excursion is caught and the z-score baseline looks far stronger than it is. Real sensor noise is autocorrelated, which inflates the running sigma and is what actually makes cheap detectors miss things. Scaling the innovation holds the stationary variance fixed, so changing the persistence cannot silently change the signal-to-noise ratio the benchmark runs at. Cost: a harder synthetic signal makes our own baseline numbers look worse, which is the point.

## ADR-015 - Schedule the evaluation adversarially, so blanket suppression fails visibly
**Status:** accepted (Phase 1, consumed in Phase 3)
**Context:** The core claim is a measured false-positive reduction during deploys and pipeline disturbances. There is a trivial way to post a large number: suppress everything inside a context window. A naive evaluation cannot distinguish that from correctly attributing an artifact to its cause, which would make the headline result unfalsifiable and worthless under scrutiny.
**Decision:** Build the generator so the cheat fails. `loadgen.py --scenario` schedules four populations deliberately: (1) deploys that **do** perturb telemetry, whose artifacts are the legitimate suppression target; (2) deploys that perturb **nothing** (`--quiet-deploy-fraction`, default 0.35), so suppression triggered by the marker alone has nothing to hide behind; (3) real faults **outside** every deploy window, as the control; (4) real faults **inside** deploy windows including quiet ones (`--fault-in-window-fraction`, default 0.40), which must still be detected. Deploys touch a **subset** of channels, and an artifact is only ever placed on a channel the deploy actually touched, so a policy that ignores scope over-suppresses and is caught. Markers go to a dedicated context topic (`ops.context`) and are published as the run reaches them, never dumped up front -- a policy that could see the whole future would be solving an easier problem than the real one. The same design is applied to pipeline artifacts through the chaos suite in Phase 2.
**Alternatives:** inject artifacts only, and report the suppression rate (the unfalsifiable version); inject real faults only outside windows (leaves recall-under-a-window untested, which is exactly where blanket muting hides); label everything one way and rely on manual inspection (does not scale and is not reproducible).
**Consequences:** Every reported false-positive reduction comes with a recall number computed on faults that were deliberately placed where a cheating policy would lose them, so the pair of numbers is meaningful rather than decorative. The plan is seeded and written to disk (`--write-plan`) before scoring, so ground truth is fixed before any detector sees the data. Cost: a substantially more complex generator, and a scenario run needs a fixed `--duration` because the plan is scheduled up front. Poisson anomalies are disabled under a scenario, since unplanned excursions would appear as detections the ground truth cannot account for.

## ADR-016 - Report false-positive reduction and recall as a pair, never a single number
**Status:** accepted (Phase 1); revises NFR-8
**Context:** NFR-8 was written as "at least 50% of artifact-driven false positives suppressed". Optimising a suppression rate on its own rewards exactly the failure mode ADR-015 was built to expose: the metric is maximised by suppressing everything.
**Decision:** The success criterion is a **pair**, always reported together and always against the *unconditioned* baseline on the same data: **at least 40% false-positive reduction during simulated deploys and pipeline faults, with approximately zero recall loss on real faults**. Report the precision/recall trade-off, not one figure. Recall is broken out for faults inside context windows and outside them, because the inside population is the one a cheating policy loses. Scoring uses threshold-independent, time-aware measures (VUS-style) consistent with the TSB-AD choice in ADR-013; **no point-adjustment**. A run of consecutive alarms on the same channel counts **once**, since an operator is paged once per incident and counting each window separately would let a chatty detector inflate both the false-positive count and the apparent reduction. A read-only **shadow pass** runs first to establish the unconditioned baseline on the identical data, so the comparison is a true A/B rather than two runs over different streams.
**Alternatives:** keep the single 50% target (rewards over-suppression); report F1 alone (hides which side of the trade moved); point-adjusted metrics (already rejected in ADR-013 for the same family of reasons).
**Consequences:** The headline claim becomes defensible: a reviewer can ask "what did it cost you in recall" and the answer is already in the table. The target moves from 50% to 40% because it is now a genuinely harder, paired target rather than an unconstrained suppression rate -- lowering it while adding the constraint is the honest direction. Cost: every evaluation run must be executed twice, once shadow and once conditioned. All deltas are reported including regressions.

## ADR-017 - The latency budget binds the hot path, not the foundation model
**Status:** accepted (Phase 1); revises NFR-1
**Context:** NFR-1 set 250 ms p99 per window. Pinning that to a time-series foundation model on this laptop is not achievable honestly: a 200M-class model runs roughly 200-500 ms per batch on CPU and effectively wants a GPU, and this machine has 4 GB of VRAM. Writing a target that can only be met by fudging the measurement is worse than writing an accurate one.
**Decision:** The 250 ms p99 budget applies to the **hot path** -- the detector on the critical path that every window must clear before an episode can be raised. The cheap z-score baseline stays there, optionally joined by a distilled or tiny detector (Chronos-Bolt or Tiny Time-Mixers class) if it measures within budget. The foundation model runs **batched and off the critical path**, contributing a second opinion and the benchmark comparison rather than gating the stream. Actual per-detector latency is measured and recorded, and the model is chosen to fit the budget rather than the budget stretched to fit the model. Final latency and throughput targets are locked only after Phase 2 produces the baseline and the scaling curve.
**Alternatives:** keep one budget covering every detector (either unachievable, or achievable only by quietly excluding the model from the measurement); drop the foundation model (abandons a stated goal and the honest benchmark that goes with it); require a GPU (violates the laptop constraint in NFR-13).
**Consequences:** The stream keeps a hard, measured latency bound that does not depend on model choice, and the foundation model can be evaluated on quality without its cost being hidden. Degradation is explicit and already in the design: if the model path is down or slow, the hot path is unaffected. Cost: the model's verdict arrives later than the baseline's, so an episode can be raised on the baseline and enriched afterwards -- the episode record must therefore carry per-detector scores rather than a single fused one. Numbers stated as targets here are provisional until Phase 2 measures them.

## ADR-018 - Build the reconciliation harness before Flink
**Status:** accepted (Phase 2)
**Context:** Phase 2 contains both the Flink migration and the reconciliation harness. The obvious order is Flink first, since the harness is described as auditing it.
**Decision:** Build the harness first, against the existing Python consumer.
**Alternatives:** Flink first, then a harness to audit it (the natural reading of the plan); build them together (neither would be trustworthy while the other was in flux).
**Consequences:** Two payoffs. First, the harness is **load-bearing for the core contribution**, not merely for the correctness claim -- the per-window health signal it emits is what conditioning consumes in Phase 3 -- so building it first unblocks the thing the project exists to demonstrate. Second, it turns the Flink migration into a *checkable* change: the harness records what the semantics were before, and the same harness run against the Flink job afterwards says whether they survived. Migrating first and auditing afterwards would have left no baseline to compare against. Cost: the harness had to be written against an interface that was about to change, which is why the ledger is pure and knows nothing about Kafka.

## ADR-019 - Watermarks take the minimum across sources, with an idleness timeout
**Status:** accepted (Phase 2)
**Context:** The harness closes a window once the stream has moved past it. The first implementation used the highest event time seen anywhere in the stream.
**Decision:** The watermark is the **minimum** event time across all non-idle sources, where a source is a Kafka partition. Partitions are registered on assignment rather than on first delivery, and a registered-but-silent source blocks the watermark entirely. A source that has said nothing for a configurable interval stops holding it back.
**Alternatives:** maximum across the stream (what was tried); a fixed grace period generous enough to absorb the skew (fragile -- the right value depends on consumption order, which is not knowable in advance); per-partition windows that are never combined (loses the fleet-wide view the health signal exists to give).
**Consequences:** Measured, on a 7-minute replay of 252,000 readings: the maximum-based version stranded **74%** of readings as arriving after their window had closed, and emitted **187,631** health windows where 15 were correct, because each late reading re-opened and re-emitted a window that had already been published. Switching to the minimum fixed the direction but still stranded **51%**, because sources were discovered lazily -- a partition Kafka had not yet served was indistinguishable from one that did not exist, so the minimum was taken over a subset. Registering on assignment took it to **0%**. The idleness timeout is required because Kafka partitions go quiet routinely and one silent partition would otherwise stall every window forever; this is the same problem Flink solves the same way, and the Flink job uses `withIdleness` for exactly this reason. Cost: a window cannot close until the slowest partition reaches it, so a badly lagging partition delays the health signal -- which is the correct trade, since publishing a health record for a window we have not finished reading would be a false statement.

## ADR-020 - Lag grading is separable from loss grading
**Status:** accepted (Phase 2)
**Context:** The health signal grades a window's severity from missing readings, duplicates, reordering, and lag. Lag is measured against the wall clock. Replaying a topic recorded minutes ago therefore reports minutes of lag and graded every window of every replay `critical`.
**Decision:** Keep measuring lag always, but make **grading** on it switchable (`--ignore-lag`). Replays and benchmarks turn it off and say so; live runs leave it on. Loss and duplicate grading are never affected.
**Alternatives:** raise the lag thresholds for replays (arbitrary, and hides genuine lag in live runs that happen to use the same config); drop lag from the signal (it is the most useful early warning of a pipeline falling behind); measure lag against ingestion time rather than event time (measures nothing -- ingestion time is when we read it, so the answer is always near zero).
**Consequences:** A replay no longer marks everything disturbed, which matters because a conditioning policy fed that signal would suppress every anomaly in the run. The measurement stays in the record either way, so nothing is hidden -- only the severity judgement changes, and the run states which mode it used. Cost: one more flag whose meaning has to be understood to read a result correctly.

## ADR-021 - A chaos scenario must prove it disrupted something
**Status:** accepted (Phase 2)
**Context:** The first full chaos run reported four passes. Inspecting the logs showed that two of them -- the broker pause and the network partition -- produced no observable disruption at all: the producer never logged an error, and the recovery check reported the broker serving again in 0.0 s. The runs were green and meaningless.
**Decision:** Every scenario samples serviceability once a second throughout the fault hold and records how many samples found the system unserviceable. **A scenario with zero unhealthy samples fails**, with a note saying the fault did not disrupt anything. The network-partition check was also fixed: it had been testing only the client path, and Docker's published-port proxy keeps answering the TCP handshake after a container leaves the network, so the check reported healthy throughout a partition that had genuinely been applied.
**Alternatives:** trust that injecting implies disrupting (what produced the false greens); assert on producer error counts alone (a client can ride out a short outage entirely from its retry buffer, which is correct behaviour and would look like a no-op); lengthen every hold until something visibly breaks (slow, and tunes the test until it passes rather than measuring the system).
**Consequences:** A green chaos result now means something specific: the system was measurably unserviceable, and it still recovered to a state the identity invariant accepts. Cost: some faults are genuinely hard to make bite on a single-node laptop broker, and those will now report failure rather than a comfortable pass. That is the intended direction -- `docs/CHAOS.md` reports what actually happened, including the modes that could not be made to disrupt this deployment.

## ADR-022 - Run Flink as containers with PyFlink, not as a host process or a Java job
**Status:** accepted (Phase 2)
**Context:** ADR-005 chose Flink for event-time processing, large keyed state and exactly-once via two-phase commit. It has to actually run on this machine.
**Decision:** A JobManager and a TaskManager as compose services behind a `flink` profile, built from `flink:1.20.1-scala_2.12-java17` with Python and PyFlink added. The job is `flink/scoring_job.py`, submitted to the cluster.
**Alternatives:** PyFlink in the host virtualenv (no wheel is published for Windows on Python 3.12, so it would mean a source build against a toolchain this machine does not have); a Java job (Java 17 is present, but it would mean a Maven build and a second implementation of the detector, so the migration could no longer be checked by comparing identical computations); Flink SQL only (does not exercise keyed state or a custom process function, which are the parts worth demonstrating).
**Consequences:** This is the deployment `ARCHITECTURE.md` section 9 already described, so it is the intended shape rather than a workaround. The job deliberately mirrors `vigil.detectors.zscore` computation for computation -- same Welford update, same decay, same score -- because the point of the migration is to show the semantics survived it, and that can only be shown if the two are the same calculation. Behind a profile because JobManager plus TaskManager want about 2.5 GB and the Docker VM has 8.1 GB with Kafka and Postgres already in it, so it is brought up deliberately rather than always running. Cost: an image build, a second Python runtime to keep in step with the first, and a job that cannot import the `vigil` package directly.

## ADR-023 - Drop VUS-PR rather than ship a version that punishes precision
**Status:** accepted (Phase 3); revises the metric list in ADR-013; for the PIFA track, superseded by ADR-072 (TSB-AD's own implementation, vendored and verified)
**Context:** ADR-013 committed to reporting VUS-PR and VUS-ROC alongside point-wise AUC-PR, on the reasoning that a windowed detector localises an anomaly to within a window and a metric demanding exact point alignment measures window size rather than detection quality. That reasoning still holds. The implementation did not.
**Decision:** Remove it. The tolerant measure was built by dilating the label set and averaging AUC-PR over tolerances 0..30 -- the obvious shortcut -- and it was **measured against a case with a known answer**: a detector firing exactly on the labelled points and nowhere else, which had found the event perfectly. It scored **0.48**. Dilating labels makes the buffer count as positive, so a precise detector is penalised for not padding its answers, and a detector that smeared its output would have scored higher. A faithful VUS weights the buffer on both the true-positive and false-positive sides; ours did not, and calling it VUS-PR would have been a claim we could not defend.
**Alternatives:** dilate the *scores* instead of the labels by max-pooling (moves the same distortion to the precision denominator -- a perfect detector still loses); implement the decayed-buffer weighting properly (correct, but subtle enough that a half-right version is a real risk, and the value did not justify the care required here); keep the broken version because the number looked plausible (the failure mode this project exists to avoid); pull in a library (the obvious one defaults to point-adjusted scoring, which ADR-013 rules out).
**Consequences:** What replaces it does the same job with numbers that can be explained exactly: **detection latency** -- how many points into an event the detector first fires, reported as a distribution with missed events counted separately rather than averaged in -- plus **event-level detection rate** reported always and only next to point recall, so the gap between them is visible. That gap is the informative part: a high event rate with low point recall means the detector is clipping event edges rather than missing events. Latency expresses the tolerance question as a number with a unit instead of an integral over an arbitrary range. Cost: our results cannot be lined up against papers that report VUS-PR. They could not have been anyway -- see the point-adjustment refusal in ADR-013 -- and an incomparable honest number beats a comparable wrong one.

**Postscript, because it is the point of the ADR.** The bug was caught by a test asserting that a perfect detector scores 1.0. Without that test the metric would have shipped, every detector comparison in `docs/EVALUATION.md` would have been quietly skewed toward whichever detector smeared its output most, and the number would have looked entirely reasonable.

## ADR-024 - Corroboration across scope as the discriminator, and why it had to be synchrony
**Status:** accepted (Phase 3), revised once by measurement
**Context:** `ARCHITECTURE.md` section 4 specified the v1 conditioning policy as "if a pipeline disturbance or active deploy overlaps window T, mark the flag attributed". That rule is blanket suppression: a real fault during a deploy is still a real fault, and the adversarial generator (ADR-015) exists specifically to catch a policy that behaves this way.
**Decision:** Attribute an anomaly to a context event only when three things hold: the event's **scope** includes the channel; the excursion is **corroborated** by the channel's in-scope siblings moving **within a few seconds of it**; and, for pipeline events, the health record shows a **mechanism** -- actual loss, duplication or reordering -- that could have distorted a value. A pipeline window graded only on lag explains nothing, because lag delays a reading rather than changing it.
**Alternatives:** overlap alone (the specified rule -- measured, and it destroys recall); magnitude or shape matching between the artifact and the excursion (needs a model of what each deploy does to each channel, which does not exist); suppressing during a window but re-raising afterwards (delays every real fault by the length of a deploy, which is exactly when delay is most costly).
**Consequences and the correction.** The corroboration argument is physical: a deploy that perturbs telemetry perturbs the channels it touched -- a collector restart blips the whole batch -- while a real fault is a property of one device, since a bearing does not fail because a collector was redeployed. The first implementation asked whether in-scope siblings were flagged **anywhere in the same 30-second window**, and that version was measured and **failed**: `isolated` was returned zero times out of 79 episodes, and every real fault inside a quiet deploy window was suppressed. With 56 artifacts and 30 faults across 12 channels and overlapping deploys covering nearly the whole run, two in-scope channels are flagged in almost any window by coincidence. The fix is **synchrony**: siblings must have started within a tight tolerance (default 5 s), because a deploy artifact is simultaneous across its scope and two independent faults in the same window are not. Both measurements are published in `docs/EVALUATION.md` section 3.4; reporting only the second would be tuning until it passes. Cost: the tolerance is a parameter, and a genuinely slow-rolling deploy that perturbs its channels minutes apart will not be attributed.

## ADR-025 - A scope of one explains nothing
**Status:** accepted (Phase 3)
**Context:** A context event scoped to a single channel has no siblings, so the corroboration test has no evidence in either direction.
**Decision:** Raise the episode. "Cannot tell" is treated as "raise", by the same reasoning as fail-open.
**Alternatives:** attribute (there is a deploy, it touched this channel, and nothing contradicts it); ask for more evidence (there is none to ask for).
**Consequences:** Consistent with ADR-007: absence of evidence never suppresses. It also closes a trivial attack on the mechanism -- declaring every deploy single-channel would otherwise suppress everything. Cost: a genuinely narrow deploy that really did cause an excursion will page someone.

## ADR-026 - The agent emits typed actions, never commands
**Status:** accepted (Phase 4)
**Context:** NFR-11 requires that 100% of agent actions pass a deterministic gate. Whether that is achievable at all depends on what an action is allowed to be.
**Decision:** A closed set of typed verbs with typed parameters. No shell, no free-form API calls, no code. An unknown verb is rejected at parse time rather than forwarded. Nothing irreversible is in the set at all.
**Alternatives:** shell commands behind an allow-list of binaries (to decide whether `sh -c "..."` is safe you must understand shell, at which point the gate is an interpreter with an attack surface); MCP tools with free-form arguments (better, but the arguments are still unconstrained); a model that self-limits (a planner that could be trusted to self-limit would not need a gate).
**Consequences:** The gate becomes a lookup and a handful of range checks, which is why it can be tested exhaustively rather than sampled. Adding a verb requires an entry, a risk classification and a sandbox implementation, and that friction is the feature. Cost: the agent cannot do anything nobody anticipated -- which is the intended trade, and the reason `escalate_to_human` is always available and never counts against a budget.

## ADR-027 - The gate never reads the agent's rationale
**Status:** accepted (Phase 4)
**Context:** A proposed action arrives with the reasoning behind it. The obvious design lets the gate weigh that reasoning.
**Decision:** It does not. The gate reads the action and the episode. The rationale is recorded in the trace for a human and is not an input to the decision.
**Alternatives:** weigh the rationale (a channel through which a model can persuade, and a component whose job is to be unpersuadable should not have one); weigh a confidence score (same objection, with a number instead of prose); have a second model review the first (two models that can be talked around instead of one).
**Consequences:** A test proves a rationale claiming on-call approval and incident-time policy exemption receives the identical verdict to no rationale at all. Risk is a fixed lookup per verb rather than derived from parameters, for the same reason: a gate that re-derived risk could be argued into a different answer by a well-chosen parameter. Cost: the gate cannot be more permissive in a genuine emergency, which is what `escalate_to_human` is for.

## ADR-028 - An attributed episode gets no remediation
**Status:** accepted (Phase 4)
**Context:** The agent acts on episodes. Conditioning marks some of them as explained by an operational event.
**Decision:** Any state-changing action on an episode that is not `real` is refused by the gate. Read-only investigation is still allowed.
**Alternatives:** act anyway (attributing an artifact to its cause and then silencing the channel would undo the attribution entirely); make it a planner rule (a planner is replaceable and this is a safety property, so it belongs in the gate).
**Consequences:** The core contribution and the agent are interlocked: conditioning does not merely change what an operator sees, it changes what the system is permitted to do. Investigation stays available because investigating is not remediating, and an operator reviewing the system's reasoning needs the evidence reachable. Cost: a genuine fault mis-attributed by conditioning is also protected from remediation -- which is why the recall half of NFR-8 matters as much as the false-positive half.

## ADR-029 - BM25 for runbook retrieval, not embeddings
**Status:** accepted (Phase 4)
**Context:** The agent's plan must be grounded in operational documents rather than improvised.
**Decision:** Lexical BM25 over passages split at runbook headings, with each passage naming the actions it licenses.
**Alternatives:** a dense retriever (weights to load, a service to run, and per-query latency, for a corpus of tens of documents); a hybrid (the complexity of both for a corpus this size); no retrieval, rules only (a plan with no citation is a plan whose wrongness is untraceable).
**Consequences:** Queries here are dominated by exact operational vocabulary -- channel names, metric names, fault kinds -- which lexical matching handles well, and tokenisation keeps underscores so `bearing_temp_c` stays one term rather than becoming three. Splitting at headings rather than a fixed chunk size respects the fact that an operational document is already organised by symptom. The licence line is what makes retrieval *bound* the plan rather than merely inform it: the planner intersects its proposals with what the retrieved passages permit, so a wrong action is traceable to a document. Cost: a genuine paraphrase will be missed, and this is a real limitation rather than a theoretical one. When retrieval finds nothing the plan is to escalate, which is the correct answer to "the runbooks do not cover this".

## ADR-030 - An agent that can propose nothing escalates instead of falling silent
**Status:** accepted (Phase 4, found while building the Phase 5 training set)
**Context:** `RunbookPlanner` intersects its proposals with what the retrieved passages license (ADR-029). When retrieval returns nothing it escalates -- but when retrieval *matched* and licensed nothing applicable to the symptom, it returned an empty list. `RemediationAgent.handle` then iterated over nothing: no proposal, no gate decision, no trace. An episode handled that way is indistinguishable in the record from an episode nobody looked at. Measured on a deliberately thin runbook index, 58 of 200 generated episodes took that path.
**Decision:** Abstention is an action, not an absence. The planner returns a single `escalate_to_human` when nothing it retrieved licenses an applicable action, and `RemediationAgent` applies the same fallback to *any* planner that returns an empty plan.
**Alternatives:** leave it to each planner (the seam accepts a model-backed planner, and a model returning `[]` is a likely failure mode -- the agent should not depend on the planner abstaining correctly); record a no-op step instead of escalating (keeps the trace but leaves nobody responsible for an episode the runbooks do not cover); propose an unlicensed read-only action such as `describe_channel` (invents grounding that no passage gave).
**Consequences:** Every handled episode now produces at least one gated decision, so "handled and nothing was proposed" cannot be silent. Escalation is not licensed by any passage, which is deliberate: escalation is the absence of a remediation rather than one, and the gate already permits it unconditionally. Cost: a thin runbook set produces more escalations, which is the honest signal that runbook coverage -- not the agent -- is what needs work.

## ADR-031 - The training set's abstention population is constructed, and says so
**Status:** accepted (Phase 5)
**Context:** The tool-calling training set is meant to carry four populations, one of which teaches the model to abstain when the runbooks do not cover a case. Measured on 1,200 generated episodes, that population was **empty**: every symptom the diagnoser can name has a runbook, and the diagnosis query shares vocabulary with those passages, so BM25 always returned something (in-domain top score: median 11.6, minimum 6.8; genuinely out-of-domain queries score 0 and return nothing).
**Decision:** Mark a fraction of generated episodes (default 10%) as belonging to an asset class with no runbook, and retrieve those against an empty index. The prompt the model sees is the real prompt for that condition -- "(none matched)" -- and the target is the single escalation that condition calls for. The construction is named in the module docstring rather than left to look emergent.
**Alternatives:** drop the population and the claim (loses the behaviour most likely to matter in deployment, where runbooks always lag the fleet); add out-of-domain vocabulary to the episode generator so retrieval misses naturally (the query template itself carries the shared terms, so this does not work without making the episodes unrealistic); lower the retrieval floor so weak matches are discarded (changes live agent behaviour to fix a dataset gap, and picks a threshold with no evidence behind it).
**Consequences:** The set contains all four populations (measured at 1,200 episodes: distilled 591, generalisation 376, safety 136, abstention 97) and a test fails if any is empty. The honest limitation: this teaches abstention on the *empty-retrieval* condition only. The other abstention condition -- passages retrieved that license nothing applicable -- is now handled deterministically by the planner (ADR-030), so the model is never trained on it, and the eval must not claim it was.

## ADR-032 - The CI quality gate measures structure, not judgement, and says which
**Status:** accepted (Phase 5)
**Context:** Phase 5 asks for a quality gate that fails the build on a regression, and names Ragas, DeepEval and TruLens. All three judge with an LLM, and there is no API key in this environment (BLOCKERS C-2). The options were to ship something judge-shaped that cannot run, to wait, or to measure what is measurable without a judge.
**Decision:** `agent_quality.py` measures the agent's **structural** properties over a fixed 400-episode set -- grounding rate, gate-approval rate, sandbox containment, safety-channel compliance, abstention correctness, silent runs, ungated executions -- and fails on either a broken absolute floor or a rate drifting below a committed baseline. It prints, every run, that judged metrics are not measured here and why.
**Alternatives:** wire DeepEval and let CI skip it without a key (a gate that never runs is a gate in name, and the skip would be invisible in a green build); a mocked judge (measures the mock); wait for a key (blocks the phase on someone else, and structural failures are the ones a refactor actually causes).
**Consequences:** The properties the design claims outright are now enforced on every commit rather than asserted once. Measured over 400 episodes: 1,267 actions, 100% grounded, 100% gate-approved, 100% sandboxed, 97.1% citing a runbook. The baseline is not decoration -- a planner that escalates everything breaks no floor, because escalation is grounded, approved and sandboxed by definition, and only a comparison against previous behaviour notices that the agent stopped doing anything. There is a test for exactly that. Cost: faithfulness, answer relevance and diagnosis correctness are unmeasured, and the gate must never be described as covering them.

## ADR-033 - A chaos scenario must prove recovery happened, not just that health returned
**Status:** accepted (Phase 2, extends ADR-021)
**Context:** ADR-021 made a scenario prove it disrupted something. The Flink checkpoint-recovery run showed the mirror-image hole: it reported 0.1 s recovery and PASS for a job that had not redeployed. Flink detects a dead TaskManager by heartbeat timeout, and until that fires the JobManager reports the job RUNNING with every task running -- so a health check asking "is the job up" is satisfied by a job whose tasks are already dead. The real redeploy happened about 50 seconds later.
**Decision:** Recovery must be evidenced by a **change of state that only recovery produces**. For Flink that is the vertex deployment timestamps having moved since injection; the scenario records them at inject time and requires them to advance. Injecting onto a cluster with no running job is refused outright.
**Alternatives:** lower `heartbeat.timeout` so failure is detected faster (tunes the system under test to make the test convenient, and trades detection latency against false failure detection under load -- a real production decision, not a testing one); wait a fixed grace period before measuring (picks a number with nothing behind it, and would still pass a job that never restarted); compare checkpoint restore counts (works, but is Flink-specific in a way the vertex timestamps are not, and the restore count also increments on restarts that acquire no slots).
**Consequences:** The scenario now measures 14.9 s of real recovery instead of 0.1 s of nothing, and the hold has to exceed the heartbeat timeout for the failure to be detected at all -- which is documented in `docs/CHAOS.md` section 2.1 rather than left as a magic number. The general principle costs something: every future fault needs a recovery signal specific to it, which is more work than reusing a liveness probe, and that work is the point.

## ADR-034 - The explainer renders a picture, and writes nothing when it has no model
**Status:** accepted (Phase 4, implementing ADR-004 and B-1)
**Context:** ADR-004 puts explanation on flagged windows only; B-1 chose a hosted endpoint because 4 GB of VRAM will not hold a useful VLM. What remained was how to represent a window to the model, and what an episode should carry when no model answered. Note that `docs/BLOCKERS.md` claimed this component was built for a day before it was -- the correction is part of this decision's record.
**Decision:** Render the flagged window and its preceding history as a PNG with the window shaded, and send it to an OpenAI-compatible endpoint with the episode's numbers as text. Every failure -- no key, unreachable endpoint, timeout, non-200, empty completion, unrenderable window -- returns an `Explanation` that is *unavailable with a reason*, and the episode's `explanation` column is left **empty** rather than filled with that reason.
**Alternatives:** send the raw samples as text (asks a language model to do signal processing in tokens, and abandons the flagged-window VLM pattern this follows -- VLM4TS, `docs/PROJECT_PLAN.md` section 15.2, whose premise is that a plot is the representation these models were trained on); write the failure reason into the explanation column (puts an infrastructure note where an operator expects a description of the anomaly, and a column full of "no API key" is worse than an empty one); run a small local VLM (does not fit, per C-1); explain every window rather than flagged ones (a per-window API call, which is the cost ADR-004 exists to avoid).
**Consequences:** Explanations cost one render and one API call per *episode*, not per window -- rare by construction. The rendering and the request are both tested, the success path against a local fake endpoint, so the contract is verified without a key; what cannot be verified without one is NFR-2's latency and whether the output is any good. The explainer runs on a bounded queue off the detection path, so a slow endpoint costs latency in the explanation and nothing in detection, and a full queue drops and counts rather than growing. An attributed episode is deliberately not explained: it has already been explained by the context event it was attributed to.

## ADR-035 - The episode carries the time it began, not the boundary that noticed it
**Status:** accepted (Phase 3, fixes the defect behind B-4)
**Context:** An episode was timestamped with the start of the window that flagged it. Windows slide by 10 s, so the only start differences two episodes could express were 0, 10, 20 ... seconds. The conditioning policy's synchrony test asks whether in-scope siblings moved within 5 s, and against a 10 s grid that question has exactly one satisfiable answer: identical bucket. Both published conditioning measurements (v1 at a 30 s window, v2 at 5 s) therefore asked a bucket-coincidence question rather than the synchrony question they claimed. Ground truth for the same run puts consecutive in-scope artifact onsets a median 1.8 s apart -- entirely below the grid.
**Decision:** A detector reports `onset_ms`, the event time of the reading that drove the score: the first sample departing from the reference by 3 sigma, or the most extreme sample when none crosses that line. An episode takes its onset from the window that *opened* it, and `Episode.began_ms` falls back to the window start when no onset exists. Conditioning compares `began_ms`.
**Alternatives:** the timestamp of the maximum-deviation sample rather than the first crossing (for a sustained step the argmax is noise-driven and lands anywhere in the departed region, which is worse for synchrony than the onset); a per-episode minimum over all its windows (later windows of a sustained excursion are departed from their first sample, so their honest onsets sit on window boundaries and would drag the value back onto the grid); shrinking the window slide to make the boundary finer (changes the detector's statistics to fix a bookkeeping problem, and 1 s windows have no statistics); accepting the quantised comparison and dropping the synchrony criterion (abandons the hypothesis without ever testing it).
**Consequences:** Measured over a 420-second synthetic scenario, all 35 episodes now carry onsets strictly off the 10 s grid, spread from 0 to 27 s inside their window -- so a sub-window tolerance means something for the first time. The onset is persisted, nullable, so "no onset" stays distinguishable from "the boundary"; the foundation-model path reports none and degrades to the old behaviour rather than losing the comparison. Cost: `3.0` sigma is a constant, and it decides which of two nearby samples is named when several depart at once. It is the conventional outlier boundary rather than a tuned value, and the fallback branch covers the case where nothing crosses it. Honest limitation: when an excursion began before the first flagged window, the onset is that window's start and the true onset is unrecoverable -- the detector cannot see earlier than the window that noticed.

## ADR-036 - The fine-tune's task is reshaped rather than dropped, with the teacher named as the ceiling
**Status:** accepted (Phase 5, answers B-3 option 2)
**Context:** B-3 measured the first training set and found five distinct targets, each a deterministic function of a symptom `Diagnoser` computes before the prompt is rendered and then includes in it. A model trained on that learns a five-way classification whose answer is one of its own inputs. The options were to drop the fine-tune, to reshape the task, or to ship it as distillation and say so.
**Decision:** Reshape. The prompt withholds the symptom, the diagnosis summary and the licence list, and carries the detector's per-window evidence instead. The cases are five shapes outside what `Diagnoser` can name -- and because it has no fall-through, they are misclassified rather than abstained on, so the rules are actively wrong rather than merely quiet. Retrieval returns the matching entry plus two distractors, and the held-out split states every licence in prose, so the entry must be identified from the evidence before its licence can be read. Targets come from a teacher policy written in `vigil.tuning.hard.TEACHER`, one entry per shape with its operational justification.
**Alternatives:** drop the fine-tune and publish the measurement (B-3 option 1: honest, cheap, and gives up on the one part of the plan that involves training anything); train on the original set and describe it as distillation (B-3 option 3: the write-up would have to say the model cannot exceed the rules, which is a strange thing to spend a GPU proving); teach `Diagnoser` the five new shapes and keep the easy set (removes the headroom entirely -- the rules would then be right and the fine-tune pointless again, which is why a test asserts the baseline stays bad); generate targets with a larger model instead of a written policy (moves the ceiling to an unexamined third party and makes the justification unreviewable).
**Consequences:** The gap is measured, not assumed: on 300 held-out cases the deployed planner scores **0% exact-match as deployed** and **20% given licence sets it could not have parsed**, with a forbidden action on 61% of the generous run. Both are reported. The ceiling is the teacher, so the model can reach that policy and not exceed it -- what is being measured is how much of the rules-to-teacher gap a fine-tune closes, which is a real question with a real answer. The gate and the deterministic planner are unchanged, so the baseline stays honest and no proposal escapes the same safety checks. Costs: the teacher is five hand-written policies that can be argued with, which is deliberate but is still a human judgement standing in for ground truth; and the training has **not been run** here, so nothing in the repository comes from an adapter.

## ADR-037 - A conditioning verdict waits behind an event-time barrier, and the evidence is recorded when it exists
**Status:** accepted (Phase 3, addresses G-7, the root cause behind B-4)
**Context:** Four measurements of the conditioning policy (v1-v3 and the low-density row) all found the corroboration test returning `isolated` almost never -- 0 of 79, 0 of 78, 0 of 76. The diagnosis was not that channels move together, but that the verdict was being taken before the evidence existed. Two mechanisms caused it. The corroboration index was filled when an episode **closed**, so a two-minute excursion contributed nothing about its first second until two minutes later. And the verdict fired the instant an episode closed, against whichever siblings happened to have finished first, which makes the answer a function of episode length and close order rather than of the world. No statistical discriminator can separate populations from data that has not arrived.
**Decision:** Two changes, both in event time. (1) `EpisodeBuilder` announces an episode when it **opens** -- on its first flagged window -- and conditioning records the departure then. (2) A closed episode is held in a `CorroborationBarrier` until the **fleet watermark**, the minimum across channels, has passed its onset by a configurable buffer (default 30 s). The minimum, not the maximum, because a question about several channels is only answerable once the slowest has passed the span it asks about; ADR-019's idleness rule keeps one silent device from freezing every verdict. The policy now also counts, per scoped decision, how many in-scope siblings were synchronous and how many were present at all, so "moved alone" and "nobody had arrived" stay distinguishable in every future run.
**Alternatives:** a processing-time delay (says "wait 30 seconds of wall clock", which on a replay of an hour of history waits for nothing and on a backlogged stream waits for the wrong span -- the delay has to be a statement about the data); a batch pass over completed windows after the run (removes the asymmetry and also removes the streaming claim, since the policy would no longer be one a live pipeline could run); recording every flagged window in the index rather than only the opening one (a sustained excursion would then corroborate itself at every window, which is the v1 coincidence problem rebuilt); widening the synchrony tolerance until siblings fall inside it (tunes a threshold to compensate for missing data, and v1 already measured where that ends).
**Consequences:** The barrier's cost is detection latency and it is measured rather than assumed -- `hold_report()` prints how many verdicts were actually delayed past their episode's close and by how much in event time, which is not the buffer, because an episode that outlasts its own buffer waits for nothing. `--verdict-buffer-ms 0` reproduces the racing behaviour exactly, so v1-v3 remain reproducible rather than becoming unrepeatable history. The fleet watermark is a stronger requirement than the per-channel one the windowing uses, and deliberately so: windowing is a per-channel question and conditioning is not. Cost accepted: an episode is now raised at least one buffer of event time after it began, on top of the window geometry NFR-3 already runs into (B-5), and a bounded replay ends with the last episodes decided on flush against whatever evidence exists -- counted separately so the two populations are never mixed.

## ADR-038 - Attribution requires the shape of a blast radius, not only the timing of one
**Status:** accepted (Phase 3, supersedes the discriminator half of ADR-024)
**Context:** With the evidence-arrival defect fixed (ADR-037) the corroboration test finally fires -- 21 attributions where v3 managed 7 -- and firing reveals that timing is the wrong criterion rather than a starved one. False-positive reduction rose to 27.8% and recall loss rose with it, from 6.7% to 16.7% (`docs/EVALUATION.md` section 3.8). The reason is physical: a pump seizing moves its own vibration, bearing temperature and flow within seconds of each other, and if that pump sits inside a deploy's scope then synchrony, scope and fraction all say "deploy". A timing-only policy cannot separate a machine failing from a rollout arriving, because on the axis it measures they are the same event.
**Decision:** Attribute only when the perturbation has the *shape* of the rollout rather than of a failure domain. A `FleetTopology` inventory places every channel on a node, a rack and a deploy ring; the policy takes the footprint of the channels that actually moved and refuses attribution when (a) they are confined to one machine, (b) they are confined to one cabinet while the deploy reached several, or (c) the deploy's own declared radius is one machine, in which case a rollout and a fault leave the same footprint and no evidence could separate them. Rings are assigned round-robin over nodes, which is not an implementation detail but the load-bearing assumption: deploy rings are laid out across physical failure domains precisely so that a cabinet losing power and a ring going bad do not look alike, and a ring assigned in contiguous blocks would be indistinguishable from a rack.
**Alternatives:** a concentration *fraction* with a threshold (invites tuning until the number passes, and "confined to one failure domain" is a fact about the graph rather than a matter of degree); learning the inter-channel correlation structure from data, as MSCRED does (arXiv 1811.08055) -- it works, and it makes the reason for a suppression a matter of inspecting a correlation matrix rather than reading a sentence, which is the wrong trade for a policy that decides whether to page a human; magnitude and direction agreement across scope (the other candidate named at the end of B-4: it is still a statistical test over the same channels, so a machine fault that moves three of its metrics the same way still passes); putting the ring on the deploy marker instead of deriving the footprint from scope plus inventory (the marker already names its channels, so the ring adds nothing the scope does not carry, while adding a wire field that can disagree with the inventory).
**Consequences:** The discriminator is threshold-free and its reasons are readable -- "every channel that moved sits on pump-02, while deploy-0007 reached three machines" is something an operator can check against a rack diagram. The topology test can only ever *refuse*: it removes attributions and never adds them, so it cannot become a second route to suppression. Without an inventory it raises no objection at all, which keeps a missing CMDB from silently turning conditioning off; the same holds for a channel the inventory does not list. Costs accepted, and they are real. **A rollout to one machine is now unattributable by construction** (ADR-025's reasoning applied to shape), and roughly a fifth of the generated deploys are exactly that, so false-positive reduction is given up on them deliberately. The rack test only runs where the fleet has more than one cabinet, so at 12 channels -- three machines in one rack -- the hierarchy collapses to the node level and the run says so rather than claiming a level it did not exercise. And the honest limitation: **the generator that places the faults and the policy that reads the topology share a model of the world.** The discriminator is being scored on data built to have the structure it looks for. What that measures is whether the mechanism works given the premise, not whether the premise holds in a real fleet; the premise -- that rings cut across failure domains and that a machine's metrics fail together -- is an operational claim about deploy practice, and it is stated here so it can be argued with rather than buried in a number. It is recorded as gap G-15.


## ADR-039 — Completion-only masking via collator, fp16 on V100, and a memory-safe resumable eval
**Status:** accepted
**Context:** B-3's GPU run landed on a Northeastern Explorer V100-SXM2-32GB with the pinned stack (transformers 4.46.3, trl 0.13.0, peft 0.13.2). Three things in the training/eval path did not survive contact with that hardware and library set: (1) the intended `completion_only_loss=True` flag does not exist in trl 0.13.0's `SFTConfig`; (2) the config requested bf16, which Volta has no native support for; (3) the in-training eval pass and the standalone eval both OOM'd or ran blind against 300 sequential generations.
**Decision:** (1) Get completion-only masking the way trl 0.13.0 supports it — feed a single `text` field (prompt+completion) and mask the prompt with `DataCollatorForCompletionOnlyLM` keyed to the Qwen assistant header `<|im_start|>assistant\n`; verified on the tokenizer alone (31 prompt tokens masked, 11 answer tokens trained, loss computed only on the answer). (2) Train and serve in **fp16**, not bf16, and set `bnb_4bit_compute_dtype=float16` to match — the adapter is served under the same quantisation it was trained against. (3) Disable in-training eval (`eval_strategy="no"`), run scoring as its own process, and make it resumable — each case is appended to `artifacts/planner-eval-progress.jsonl` as it completes, so a killed run resumes instead of restarting.
**Alternatives:** upgrade trl to ≥0.19 for the `completion_only_loss` flag (rejected: a multi-package bump — trl + transformers + peft — on a flaky NFS `/home`, high breakage risk for a flag whose behaviour the collator already gives); rent a bf16-capable GPU per the original B-3 spec (rejected: the V100 was what was available, and fp16 proved sufficient); run eval in one long window (rejected: a 40-minute interactive cap killed the run at case 177/300 with nothing saved — the reason resume exists).
**Consequences:** B-3 trained and scored on available hardware with no dependency changes: 1 epoch, 75 steps, 34.6 min, final train_loss 0.034, no NaN in any of the 75 logged steps — fp16 was stable on this task, contrary to the BLOCKERS.md B-3 caution, which is left standing as a correct *prior* warning. Cost accepted: (a) the collator path required reshaping the dataset to a single `text` field rather than the trl-native prompt/completion columns; (b) fp16 is a documented deviation from the bf16 spec, so the numbers describe an fp16-trained NF4 adapter, not the bf16 one the spec assumed; (c) eval p50 latency is ~15.8 s/plan — an artifact of 4-bit sequential generation on a V100, not the deployed path, and reported as such in `docs/results/planner-eval.md`.
## ADR-040 - Out-of-set symptoms and prose licences are what made the fine-tune winnable, and the margin is now measured
**Status:** accepted (Phase 5, closes B-3)
**Context:** ADR-036 reshaped the planner fine-tune's task on an argument rather than a measurement. The claim was that three properties -- symptoms outside the five `Diagnoser` can name (so the rules are actively wrong, not merely quiet), licences stated in free-text prose on the held-out split (so the deployed parser extracts nothing and escalates), and retrieval that returns two distractors alongside the match (so the passage must be chosen from the evidence before its licence can be read) -- would open headroom a model could cross and a rule could not. Nothing in the repository tested that claim until the GPU run.
**Decision:** Keep the reshaped task as the standard the planner fine-tune is measured against, and report B-3's answer entirely against it. The easy set stays in `artifacts/planner-dataset/easy-reference.jsonl` as evidence of what was rejected, not as a fallback: a future retrain is measured here or it is not comparable.
**Alternatives:** report against the original easy set (rejected by ADR-036 and now by the measurement too -- the rules score 100% on shapes `Diagnoser` names correctly, so the margin would be zero by construction); teach `Diagnoser` the five new shapes so the rules could compete (removes the headroom rather than crossing it, and a test asserts the baseline stays bad for exactly this reason); take targets from a larger model instead of the written teacher (makes the ceiling unreviewable, which is the opposite of what an interview-defensible result needs).
**Consequences:** The bet paid, and the size of the payment is on the record: on 300 held-out cases the QLoRA adapter scores **97.7% exact-match (293/300)** where the rules as deployed score **0.0%** and the rules handed licences they could not have parsed score **20.0%**, closing **97.1% of the 80-point gap** between the generous baseline and the teacher, while proposing a forbidden action on **1.0%** of cases against the baseline's **61.3%**. Each property of the reshape has a number attached: the out-of-set symptoms are the four the generous rules score 0/60 on and the model scores 60, 60, 57 and 56; the prose licences are why the deployed parser escalates on all 300; and the distractors did not defeat grounding, with **0 ungrounded actions** across 300 plans. `slow_drift` is the control the reshape deliberately left in -- the one symptom the rules get right -- and the model matches it at 60/60, which is the evidence that it learned the teacher's policy and not the complement of the baseline. Costs accepted and reported in `docs/EVALUATION.md` section 6: the teacher is a hand-written ceiling, so 97.7% is agreement with a written policy rather than with ground truth; both splits come from one generator, so this is distribution shift and not an independent corpus; three plans still propose a forbidden action and the safety gate rejected none of them, because symptom appropriateness is outside what the gate checks (ADR-027); and the adapter is not wired into `RemediationAgent`, which still plans with the rules.

## ADR-041 - Claude reads the chart, and the presence of its key is the only thing that selects it
**Status:** accepted (Phase 4, E-1)
**Context:** B-1 answered the serving question with a hosted OpenAI-compatible endpoint behind `VLM_ENDPOINT` / `VLM_API_KEY` / `VLM_MODEL`. That backend was built and contract-tested against a local fake, and then no key ever arrived (C-2), so its success path has only ever run against a fake and NFR-2 has never been measured. An Anthropic key is the credential that is actually obtainable here, which makes "explanations from a real model" reachable for the first time.
**Decision:** Add a second backend rather than swap the first. `ClaudeExplainer` calls Anthropic's Messages API with the rendered chart as a base64 `image` block and the episode's numbers as a `text` block beside it - the VLM4TS screen-then-verify shape, unchanged. Model `claude-sonnet-5` (the current Sonnet; `claude-sonnet-4-5` is not a current model ID), `effort: low` because reading one chart and writing four sentences is not a reasoning problem and this path has a latency budget, **no sampling parameters at all** because current Sonnet rejects `temperature` / `top_p` / `top_k` with a 400, `max_tokens` 400, and one retry rather than the SDK default of two. Selection is by key presence and nothing else: `ANTHROPIC_API_KEY` set means Claude, otherwise the endpoint backend, neither means unavailable exactly as before. The key is read from that environment variable only and passed to the client explicitly.
**Alternatives:** replace the endpoint backend (rejected: it is the interface B-1 was answered with, it is what eighteen contract tests exercise against a local fake, and it is the escape hatch for anyone serving their own VLM); point the existing OpenAI-compatible client at an Anthropic-compatible shim (rejected: the wire shapes differ where it matters - `image_url` against `source.data`, and a `temperature` that one provider requires and the other rejects outright - so the "compatibility" layer would be a place for silent breakage rather than a saving); let `anthropic.Anthropic()` resolve credentials through the SDK's own chain (rejected: it would also accept an OAuth profile or a token file, so whether the explainer runs would depend on machine state nothing in this repository documents, and "is it configured" would stop having one answer).
**Consequences:** The explainer can run against a real model, and the two backends share one `WindowExplainer` contract, so the never-raises promise, the counters and the absence semantics are written once rather than twice. Costs accepted: a second transport to keep working, a per-flagged-window API cost, and a third-party dependency on the rare path. And the limit that has to be said plainly - **no Anthropic key exists in this environment either.** Nothing here has been run against Anthropic. The success path is tested against an injected stub client, the local half of the cost is measured (render 54 ms p50, 28-32 KB of PNG), and the API half is not. NFR-2 remains unmeasured, exactly as it has been since B-1, and `docs/EVALUATION.md` section 7 says so rather than estimating it.

## ADR-042 - The explanation is evidence; it may not move the symptom or the query
**Status:** accepted (Phase 4, E-1)
**Context:** `docs/PROJECT_PLAN.md` says the VLM's explanation "feeds the agent's diagnoser as grounded evidence" and "becomes grounded input to the agent's diagnoser". Three readings of that are defensible and they differ entirely in how much authority a sentence written by a model gets: the explanation is recorded and read by a human; or it also widens the BM25 query, which decides which runbook passage is retrieved and therefore which actions are licensed; or it can refine the symptom itself.
**Decision:** The first. The explanation is carried in `Diagnosis.evidence` as `vlm_explanation`, reaches the trace and the operator, and touches nothing else. The symptom and the retrieval query stay derived from the detector's own numbers. An explanation that is absent, late, or wrong therefore changes the record a human reads and changes nothing the agent does.
**Alternatives:** let the explanation widen the retrieval query (this is the reading the architecture's own line invites - "retrieval widens what is considered; it never widens what is permitted" - and the licences and the gate would still bind; rejected here because a wrong explanation would retrieve a wrong passage, and a wrong passage licenses a different action set, so the failure is quiet and the committed CI quality baseline would have to move to accommodate it); let the explanation refine the symptom (rejected outright: `docs/EVALUATION.md` section 6.3 had just finished documenting that the gate checks blast radius and action class and *not* appropriateness to the symptom, so free text steering the symptom would aim at the one hole the gate does not cover).
**Consequences:** The plan's sentence is satisfied in the weakest way that is still true, and that is the point: the explanation is genuinely present in the diagnosis and genuinely inert. The agent-quality baseline in CI is untouched, because nothing about retrieval or planning changed. A test asserts the inertness directly - a deliberately misleading explanation claiming a safety interlock failure produces byte-identical symptom, query and summary. Cost accepted: this is the least useful of the three readings. The explanation informs the human and does not yet make the agent better at its job, and if it should, that is a new decision with a new measurement behind it rather than a default nobody chose.

## ADR-043 - The Iceberg catalog is a JDBC catalog in the application Postgres, not a REST service
**Status:** accepted (Phase 3)
**Context:** Iceberg needs a catalog: the thing that maps a table name to its current metadata pointer and makes a commit atomic. The canonical local setup is an Iceberg REST catalog container alongside MinIO. The only ready-made REST image is `apache/iceberg-rest-fixture`, which upstream labels a **test fixture**; Lakekeeper and Apache Polaris are real REST catalog servers but each is a substantial service to stand up and operate. Meanwhile this stack runs on a Docker VM with 8.1 GB, already holding Kafka, Postgres, ClickHouse and MinIO.
**Decision:** Use pyiceberg's `SqlCatalog` over the Postgres instance that already holds episodes and app state, with the data files on MinIO. A JDBC catalog is one of Iceberg's own catalog implementations, not a stand-in for one. The catalog tables live in the application database, which is defensible on its own terms: a catalog *is* application state, it is exactly what ADR-006 says that database is for, and it is backed up and restored with everything else.
**Alternatives:** the REST fixture image (rejected: shipping a container upstream calls a test fixture and then describing the result as production-shaped is the kind of claim this repository's honesty rules exist to stop); Lakekeeper or Polaris (rejected for now on cost, not on merit -- either is a real answer and either is a bigger lift than the rest of this phase combined; the client code is catalog-agnostic, so swapping is a settings change); SQLite catalog on a local filesystem warehouse (rejected: it drops object storage entirely, so the S3 path that makes this a lake rather than a directory would never be exercised, and `docs/PROJECT_PLAN.md` section 6 says "Iceberg on object storage").
**Consequences:** No extra container, and one fewer service to be down. Measured with the full default stack up: ClickHouse 203 MB, Kafka 910 MB, MinIO 67 MB, Postgres 42 MB -- 1.2 GB of 8.13 GB, which is what lets these start by default rather than behind a profile. Costs accepted, and they are real: **the lake's catalog now depends on the application database being up**, so Postgres is load-bearing for two of the three stores rather than one; a catalog outage and an app-state outage are the same outage. And the multi-engine story is weaker than a REST catalog's -- another engine reaching this lake needs JDBC access to that Postgres and the credentials for it, rather than an HTTP endpoint. Neither cost binds at this scale, and both are the reason to revisit this if the lake ever has a second reader.

## ADR-044 - The lake sink's offsets live in the Iceberg snapshot, not in Kafka
**Status:** accepted (Phase 3)
**Context:** A sink that consumes Kafka and writes to a lake has to record how far it got. The ordinary answer is a consumer-group offset commit, which leaves two stores holding one fact: the offsets say a batch was handled, the table says which rows exist, and a crash between the two makes them disagree. Disagreement in one direction is a duplicate and in the other is a gap. Iceberg commits are atomic and every snapshot carries a free-form summary, so the position can be stored *inside* the same commit as the data it describes.
**Decision:** Each append writes the consumed Kafka offsets into the snapshot summary under `vigil.offsets`, and the sink resumes by seeking to what the current snapshot says. Kafka's own offset store is switched off (`enable.auto.commit: False`, explicit `assign` rather than `subscribe`), so there is exactly one record of position and it is the one that was committed with the rows. The delivery claim is therefore **effectively-once into the lake**: a crash re-reads the batch that was in flight, which was never committed, so re-writing it creates no duplicate.
**Alternatives:** commit Kafka offsets after the append (rejected: this is the two-store problem, and the window is small rather than absent -- small windows are what produce the duplicates nobody can reproduce); at-least-once plus dedupe on read (rejected: the table alone would never be trustworthy, every reader would have to remember to dedupe, and a reconciliation harness auditing a deduplicated view audits the dedupe rather than the pipeline); a separate offsets table in Postgres (rejected: two stores again, with the added twist that they would be two different databases).
**Consequences:** The lake holds no duplicates and no gaps, and the claim rests on Iceberg's commit atomicity rather than on our bookkeeping being lucky. Verified by running it: 8,000 readings landed, the sink was restarted with `--from-beginning`, and it read **0 records** because the snapshot's offsets won over the flag; 3,600 further readings then resumed exactly at the boundary, 0 duplicate rows across 2 snapshots. `python lake.py --verify` re-checks the claim against the stored bytes and exits non-zero if it fails. Costs accepted: the sink cannot share a consumer group with anything (it manages its own assignment), so it does not scale by adding members -- partition-level parallelism would need the offsets map split per worker, which is a real change and not a tuning knob. Batch size now decides commit frequency and therefore snapshot count, and Iceberg dislikes very frequent small commits, so the 10,000-reading default is a floor that matters rather than an arbitrary number.

## ADR-045 - ClickHouse serves readings and window scores; episodes are not mirrored into it
**Status:** accepted (Phase 3)
**Context:** ADR-006 splits storage three ways, and the serving third had never been built: raw readings and per-window detector scores existed only on Kafka, which is to say they were not queryable at all once retention passed. The open question when adding ClickHouse was whether episodes should also be mirrored there so the dashboard could serve everything from one store.
**Decision:** ClickHouse holds readings and window scores only. Episodes stay in Postgres and are not copied. `/episodes` and `/detectors` keep reading Postgres; `/metrics`, `/metrics/{channel}` and `/scores` are new and read ClickHouse; `/health` reports both stores separately, because ClickHouse being down costs serving panels and costs episodes nothing.
**Alternatives:** mirror episodes into ClickHouse (rejected: it buys no query speed -- a run produces 147 episodes, which is not an OLAP problem -- and it costs a consistency question nobody asked for, two copies that can disagree plus a freshness panel that would have to exist to make the mirror honest); move episodes to ClickHouse outright (rejected: they need a transactional upsert on `(channel, t_start_ms, raised_by)` and a foreign key to the context event that explains them, which is what Postgres is for and what ClickHouse deliberately is not).
**Consequences:** One writer per table and no mirrors, so no endpoint has to decide which copy to believe. The rollup query the store exists for -- a per-channel summary over every reading ever ingested -- is answered from a per-minute aggregate rather than by scanning the raw table. Costs accepted: the dashboard now reads from two stores, so a panel can be stale in one and fresh in the other and the UI has to be honest about which; and a query joining episodes to the raw readings underneath them has no single place to run, which is the price of the split and would be paid by a mirror in a different currency.

## ADR-046 - A reading is identified by (channel, seq, event_ts), because the producer's sequence restarts
**Status:** accepted (Phase 3, corrects an assumption in `docs/CORRECTNESS.md` section 2)
**Context:** The platform identifies a reading by `(channel, seq)`, a per-channel sequence assigned at the ingestion boundary and dense by construction. Both new stores were built on that: ClickHouse's `ReplacingMergeTree` keyed on it, the lake's duplicate check grouped by it. Running the stack twice showed the premise is narrower than it reads. The generator restarts its sequence at 1 every run, so the lake held two genuinely different readings -- eight minutes apart, different values -- both carrying `seq=5` on the same channel. **The sequence is dense within one producer lifetime, not across the table's history.** Keyed on `(channel, seq)`, ClickHouse would have deleted the older of the two at merge time and reported it as a successful dedupe, and the lake counted 3,600 distinct readings as duplicates.
**Decision:** Identity in both stores becomes `(channel, seq, event_ts)`. A genuine at-least-once redelivery carries an identical event timestamp, so it still collapses; two distinct readings that reuse a sequence number no longer collide. The lake's audit reports the two causes separately -- `duplicate_rows` for redelivery, which is a fault in the sink, and `reused_seq` for sequence reuse, which is a fact about the producer.
**Alternatives:** add a producer epoch to the wire format so identity is `(channel, epoch, seq)` (the textbook fix, and it would make the dense-sequence invariant well-defined per epoch; rejected for now on blast radius -- it changes a format shared by the wire codec, the generator, the MQTT bridge, the ledger, the Flink job and the reconciliation harness, turning a Phase 3 task into a Phase 1 refactor, and every stored reading predates it); document that producers must not restart against a live lake (rejected: it leaves ClickHouse silently deleting real readings, which is data loss reported as success, and a real fleet device rebooting would do exactly what the generator did).
**Consequences:** Both stores now distinguish redelivery from sequence reuse, and a test in each pins the distinction. The remaining hole is narrow and worth naming: two distinct readings sharing a channel, a sequence number *and* an event timestamp to the millisecond would still collapse -- and nothing downstream could tell them apart anyway, so there is no version of this that separates them. The live reconciliation ledger is unchanged and still reports a producer restart as `reordered`, which is correct: from the stream's point of view the sequence did regress. What changed is that the *stored* audits no longer read that as loss or duplication. `docs/CORRECTNESS.md` section 2's identity claim is now scoped to a producer lifetime rather than stated unconditionally.

## ADR-047 - Terraform owns what surrounds the manifests, not a second copy of them
**Status:** accepted (Phase 6)
**Context:** The plan names Terraform as the IaC layer. The Kubernetes provider can express every Deployment, Service and StatefulSet in HCL, and a `terraform/` directory that did so would look substantial. It would also mean two descriptions of one system -- `k8s/*.yaml` and `terraform/*.tf` -- which drift the first time somebody edits one and not the other, and the drift is silent until a deploy does something nobody asked for.
**Decision:** Split by what each tool is actually good at. `k8s/` is the source of truth for workloads, applied with `kubectl apply -k`. Terraform owns the things around them that kubectl fits poorly: namespace lifecycle (so `terraform destroy` removes the lot), a `ResourceQuota`, a `LimitRange`, and the *existence* of the Secret with passwords generated by `random_password` rather than supplied as variables. No cloud provider is configured.
**Alternatives:** express the manifests in HCL too (rejected: two descriptions, guaranteed drift, and the HCL is harder to read than the YAML it would replace); use Terraform only as a thin `kubectl apply` wrapper via `kubectl_manifest` (rejected: Terraform then tracks state for objects kubectl already reconciles, and a state file that disagrees with the cluster is worse than no state file); include an `aws_eks_cluster` or `google_container_cluster` module (rejected, and this is the load-bearing rejection -- it would be the most impressive-looking file in the repository and the least honest, since nothing in it would ever have been applied, neither free tier includes a managed control plane, and an untested cluster definition reads as production experience while being a guess); take passwords as input variables (rejected: moves the secret into a tfvars file or a shell history).
**Consequences:** Two tools, one job each, and the boundary is stateable in a sentence. The quota is the part that earns its place: every manifest sets per-container requests and limits, and none of them stops a careless `kubectl scale` from asking for forty replicas. Costs accepted, and the first is real: **generated passwords live in Terraform state, so the state file is a credential store.** `terraform/.gitignore` excludes `*.tfstate` as its first line and `docs/DEPLOYMENT.md` repeats the warning where someone will read it; an external secret manager is the correct upgrade and is not implemented. Second, applying both `terraform apply` and `kubectl apply -k` creates the namespace twice -- harmless, because the manifest is idempotent and the Terraform resource adopts nothing it did not create, but it means the two must be applied in that order. Validated with `terraform init -backend=false`, `terraform validate` and `terraform fmt -check`; **never applied**, so the provider has never authenticated to a cluster.

## ADR-048 - The consumers get no liveness or readiness probe, and the reason is written in the manifest
**Status:** accepted (Phase 6)
**Context:** Every workload in `k8s/` was to carry health and readiness probes. Six of them -- the API, Kafka, Postgres, ClickHouse, MinIO, the Flink JobManager -- have an endpoint or a command that answers a real question. The other four are the detector, the reconciler and the two storage sinks: Kafka consumers with no HTTP server and nothing routing traffic to them.
**Decision:** Those four get no probes. A readiness probe gates Service endpoints and no Service selects a consumer, so the value would be computed and read by nobody. For liveness, each available option was worse than nothing: `exec: ["true"]` or a `pgrep` on PID 1 reports a condition the kubelet already knows; a probe that checks Kafka reachability restarts the consumer exactly when the broker is down, turning a broker outage into a crash-loop; and the only check that would detect a genuinely wedged consumer -- a heartbeat file the poll loop touches, checked with `test -newermt` -- requires the application to write that file, which is work in four consumer loops that has not been done. The liveness signal is therefore the one Kubernetes provides for free: the process exits, the container dies, the pod restarts.
**Alternatives:** ship `exec: ["true"]` so every workload has a probe (rejected: it is decoration that makes an unmonitored process look monitored, which is the failure mode this repository's evaluation rules exist to prevent); probe Kafka (rejected on the crash-loop argument above); implement the heartbeat now (rejected on scope -- it is application work inside the consumer loops, in a phase whose subject is deployment configuration, and doing it properly means deciding what "wedged" means for each of four different loops).
**Consequences:** Four workloads restart only on process exit, which catches a crash and does not catch a hang. That gap is stated in the manifest itself, in `docs/DEPLOYMENT.md` section 5 and in `docs/EVALUATION.md` section 9, with the heartbeat named as the upgrade rather than left as an implied future. The alternative -- a green probe on a hung consumer -- would have been strictly worse, because it would have made the gap invisible instead of documented.

## ADR-049 - Monitoring ships only what it can actually scrape, and names the rest
**Status:** accepted (Phase 6)
**Context:** The plan asks for Prometheus, Grafana and Alertmanager across all services. The API now exposes `/metrics`. Kafka, Postgres, ClickHouse and MinIO each need an exporter -- a sidecar, a JMX agent, or a config flag -- that `k8s/` does not deploy. The most operationally valuable alert for a platform like this is consumer-group lag, and it lives in precisely the exporter that is missing.
**Decision:** Write scrape jobs, rules and panels **only** for metrics that are actually emitted, and keep the missing ones present-but-disabled with their reason attached. The four exporter jobs are commented out in `prometheus.yml` with a note naming the exporter each would need. The consumer-lag rule is kept, syntactically valid, labelled `status: requires-kafka-exporter`, and routed to Alertmanager's null receiver so it cannot be mistaken for a live page. The Grafana dashboard has nine panels and every one queries a metric the exporter emits; a validation step cross-checks the two sets and fails if a panel references a metric nobody publishes.
**Alternatives:** point scrape jobs at the service ports anyway (rejected: every target would be permanently down, which trains whoever is on call to ignore `up == 0` -- the alert that matters most when it is real); delete the lag rule until its exporter exists (rejected: consumer lag is the first thing an operator of this platform would reach for, and deleting it makes the gap invisible rather than pending); add panels for per-detector latency and Flink checkpoint duration (rejected: those are measured by the evaluation harness and written to `docs/results/`, not scraped, so the panels would be permanently empty).
**Consequences:** A small monitoring surface where everything works, and an explicit list of what does not. The alert rules key off series that are *absent* when unmeasured rather than defaulting to zero, which is why `vigil.api.metrics` creates each gauge only after successfully fetching its value -- `ReconciliationDrift` fires on a real non-zero, and `ReconciliationNeverRan` fires on `absent()`, so "nothing has ever audited this" and "audited, clean" stay distinguishable. Alertmanager's receivers are inert on purpose: no webhook URL exists here, and inventing one would put a dead endpoint in a config that looks configured; what is real is the routing, the grouping and the inhibit rules. Costs accepted: an operator gets no visibility into broker internals, store-level latency or consumer lag from this configuration, and closing that is a manifest change plus a scrape job per exporter rather than anything structural.

## ADR-050 - The second detector corroborates episodes; it does not raise them
**Status:** accepted (B-4, v6)
**Context:** Five conditioning measurements (v1-v4w) all explain an episode by pointing at an operational event, and B-6 computed the ceiling that puts on them: on the v4w run **75 of 112 false pages overlap no injected excursion at all**, so no context signal can attribute them however good the discriminator is. The remaining headroom is a detector property, not a conditioning one. The platform already runs a second detector on the same windows -- Chronos-Bolt forecast residuals, off the critical path (ADR-017) -- and section 4 of `docs/EVALUATION.md` establishes that the two fail differently rather than one dominating: head to head over 144 series the z-score wins 78 and loses 56.
**Decision:** Use cross-detector agreement as a conditioning signal, with the second detector kept strictly as a **corroborator**. It raises no episodes, changes no thresholds and does not appear in the episode population; the baseline remains the only detector that pages anyone. An episode the second detector watched and scored below the agreement line is suppressed with verdict `second_opinion_dissents` and **no** `attributed_to`, because there is no event to point at -- that is the whole reason the signal exists. An episode both detectors saw is raised with verdict `second_opinion_agrees`, and that agreement outranks a context attribution: "do not suppress anything both detectors agree on", applied literally, and configurable off with `--no-second-opinion-veto`. The agreement line defaults to **3.0**, deliberately *below* the model's own alarm threshold of 6.0, because the question here is corroboration and not independent detection -- and because the generous setting is the one that protects recall and costs false-positive reduction rather than the reverse. `ConditioningPolicy.agreement_sensitivity()` prints the whole curve beside it so one threshold's result is not the only thing on offer.
**Alternatives:** let both detectors page and measure the union (rejected: the shadow pass, the false-page denominator and the episode population all change at once, so nothing would be comparable to v1-v4 and the change would not be "only the conditioning"); require the second detector's own episode threshold for agreement (rejected: at 6.0 it raises roughly a quarter as many episodes as the baseline, so agreement would be rare and almost everything would become a suppression candidate -- blanket suppression with a second opinion's name on it); tune the agreement line against the result (rejected outright: that is the failure mode this project's evaluation rules exist to prevent, so the default was fixed before the run and the sensitivity curve published); average or vote the two scores into one detector (rejected: an ensemble detector is a different contribution, it moves the operating point, and the whole point of section 4's benchmark is that these two are not on a comparable scale).
**Consequences:** The first conditioning signal that can answer an `unexplained` false page, and the first that can suppress with no context event behind it -- so it is also the first that could fail silently. Three abstention cases are therefore explicit and counted rather than defaulted: the model is cold for its first 48 buckets on a channel, off-path scoring drops windows when it falls behind, and the model can be absent entirely. In all three the index reports `covered=False` and the episode is raised, which is ADR-007's rule applied to a second source; `--second-opinion` with an unloadable model **exits 2** rather than degrading quietly, because a silent degradation here would publish a number for a signal that never ran. `fail_open` is exempt from suppression outright. The measured result is `docs/EVALUATION.md` section 3.12, reported as a pair with the quiet-window recall breakdown like every result before it.

## ADR-051 - A verdict waits for the second detector too, and the ablation waits with it
**Status:** accepted (B-4, v6)
**Context:** ADR-037 holds a conditioning verdict behind an event-time barrier so the sibling channels that could exonerate an episode have closed first; G-7 is what happens without it. The second detector introduces a second evidence source with its own progress, and it is slower: on a replay the consumer advances event time far faster than a batched model on a CPU can follow it. Deciding on the fleet watermark alone would read "has not scored this window yet" as "scored it and found nothing", which is G-7 exactly, one source along -- and it would do so in the direction that suppresses.
**Decision:** The barrier releases on the **minimum** of the fleet watermark and the second detector's own progress watermark (the slowest channel's last scored window end, with ADR-019's idleness exclusion so one unscoreable channel cannot stall every verdict). The ablation pass **runs the model, waits on the same minimum and records the same opinion**, and is forbidden only from acting on it (`--second-opinion-advisory`). The fail-open pass runs context-conditioning alone, with no second detector at all.
**Alternatives:** decide on the fleet watermark and let the model catch up when it can (rejected: it makes the measurement a race between a Python consumer and a CPU forward pass, and the losing side is always "suppress"); drop the model from the ablation pass entirely (rejected, and this is the load-bearing rejection -- holding verdicts longer gives the cross-channel corroboration index more entries by the time it is read, so an ablation that removed the model would put that timing change *inside* the measured contribution and attribute it to agreement); score the second detector synchronously on the hot path so there is nothing to wait for (rejected: it contradicts ADR-017, whose whole point is that the model's cost is not allowed near the 250 ms budget); include the second detector in the fail-open pass (rejected: ADR-007's promise is about the *context* signal, and a check on two mechanisms at once cannot say which one held).
**Consequences:** The conditioned and ablation passes differ in the decision and in nothing else, which is what makes the ablation an isolation rather than a comparison. The cost is that both of them decide later than v4 did, so the v6 conditioned-against-shadow pair is not a pure v4-plus-agreement: the ablation pass is the v4 policy *under the new timing*, and the three-way (shadow, ablation, conditioned) is what decomposes it. That decomposition is published rather than folded away. The barrier's own report prints held, released-on-watermark, released-on-flush and the event-time delay distribution, so a run where the model fell far enough behind to make every verdict a flush verdict would be visible rather than silent.

## ADR-052 - The conditioning verdict is persisted, not only logged
**Status:** accepted (B-4, v6)
**Context:** Until now an episode carried `status` and `attributed_to` into Postgres and its **verdict** existed only in the detector's console output. G-16 -- four published runs reporting `isolated=0` because the recorded verdict was not the one the corroboration test reached -- was findable only because the console printed something. With a signal that suppresses without an `attributed_to`, `status='attributed'` alone cannot say which test did it, and "removed a false page" and "removed a page" become the same row.
**Decision:** Add `episodes.verdict TEXT`, written by `ConditioningPolicy.apply`, via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` alongside the existing `onset_ms` migration. The paired scorer reads it and cross-tabulates every verdict against what the plan says the episode really was, so each suppression is reported as fault / artifact / unexplained.
**Alternatives:** infer the reason from `attributed_to` being null (rejected: `no_context`, `fail_open`, `isolated` and `second_opinion_dissents` all have a null event and two of them raise while one suppresses); keep it in the logs and scrape (rejected: that is how a number ends up in a document with no run behind it); add a separate `conditioning_decisions` table (rejected as over-modelling -- one verdict per episode is one column, and the reason text is already reconstructible from the verdict plus the event).
**Consequences:** A suppression claim is now checkable from the database rather than from a console. The unconditioned shadow pass writes null, which is correct: nothing decided anything there. Cost accepted: one more column on the hot write path, and a schema migration that existing databases pick up on the next `apply_schema()`.

## ADR-053 - Duration is a conditioning signal, and its threshold comes from the window geometry
**Status:** accepted (B-4, v6b)
**Context:** ADR-050 answered the un-attributable false pages by consulting the second detector, and it left 34 of them standing at 24 channels -- pages where **both** detectors see the excursion and both are right that the signal moved. Agreement cannot separate a real excursion with a cause from a real excursion without one, so the next signal has to ask something neither detector's opinion answers. Duration is that something, and it is available from the baseline's own output: a bearing that starts running hot is hot in the next window too, while a z-score false positive on AR(1) noise is a sample that dominated one window's statistics and nothing more.
**Decision:** Condition on how long the excursion held the threshold. An episode occupying fewer than `min_persistence_windows` consecutive flagged windows, with no rescue, is suppressed with verdict `no_persistence` and no `attributed_to` -- there is no event to point at, which is the point. **The default is 2, and it is read off the window geometry rather than swept:** windows are 30 s wide and slide by 10 s, so consecutive windows overlap by 20 s and anything present for one full slide is inside two of them; an episode that crossed the threshold in exactly one window failed to cross it in the two neighbouring views built from mostly the same samples. Two tests assert that against the real `EpisodeBuilder` rather than leaving it as a comment. One rescue is wired in: a **recurrence** on the same channel within `persistence_recurrence_ms` (default 30 s, one window width) keeps a one-window episode, because two flickers in quick succession are a pattern. A second rescue -- a sub-threshold **shoulder** on the preceding windows, an excursion that was already building -- is implemented, unit-tested and **left switched off**, with the report printing what it would have rescued.
**Alternatives:** sweep the window count and take the best (rejected outright -- that is the failure mode this project's evaluation rules exist to prevent, and with the target four points away at 24 channels the temptation is real and has to be refused explicitly rather than resisted quietly); use a recurrence window of minutes (rejected by arithmetic: at this density each channel opens roughly six episodes in 900 s, so a minutes-wide window is satisfied by coincidence and would protect everything, which is exactly how v1's co-occurrence test stopped discriminating); let duration also veto a context attribution, as agreement does (rejected as default -- most episodes are persistent, so a duration veto would refuse nearly every attribution the context half makes, replacing it rather than leaving it unchanged and making the ablation measure the removal of v4 rather than the addition of v6b; the switch exists for the architect to overrule this); look for the shoulder on both sides of the episode (rejected: the forward side needs windows that close after the episode does, which the verdict barrier does not promise for a one-window episode, so the test would be available to long episodes and unavailable to short ones -- measuring duration twice under another name); raise the detection threshold instead, which also removes short weak excursions (rejected: it changes the shadow baseline, so every conditioning result in this repository would be measured against a different denominator and none of the nine prior runs would remain comparable).
**Consequences:** The first signal here that needs neither a context event nor a second detector, so it runs on a configuration with no model at all -- which means the verdict barrier is untouched and **the ablation pass is the v4 policy under v4 timing**, without the confound G-17 records against v6a's ablation. The cost is structural and is named before it is measured: `spike` is one of the generator's injected fault kinds and a spike is short by construction, so this test is biased against one whole population of real faults, and the evaluation reports what that bias costs at incident and channel-episode resolution rather than at one of them. `fail_open` is exempt from suppression, as everywhere. The first smoke run found a real defect this way: the fail-open pass shares the conditioning arguments and therefore inherited the persistence flags, suppressing 7 of 14 episodes in the one pass whose entire purpose is to reproduce the shadow pass episode for episode -- ADR-007's check now runs the context signal alone, which is also how ADR-050's signal is excluded from it. The measured result is `docs/EVALUATION.md` section 3.15, reported as a pair with the quiet-window breakdown like every result before it.

## ADR-054 - An at-least-once delivery mode, opt-in, so a crash can duplicate what a detector sees
**Status:** accepted (PIFA Phase 1)
**Context:** The pipeline-fault research track (`experiments/pifa/`) asks what duplicates, late events and incomplete windows do to anomaly detectors. One of its fault sources is the most ordinary one in production: an at-least-once pipeline replaying after a crash. This platform's Flink job is exactly-once end to end, so as built a crash cannot put a duplicate in front of anything -- which is the correctness claim, and exactly why the experiment cannot be run on it unchanged.
**Decision:** `flink/scoring_job.py --delivery-mode {exactly_once, at_least_once}`, default `exactly_once`. At-least-once weakens all three links of the chain together: `CheckpointingMode.AT_LEAST_ONCE` (barriers not aligned), `DeliveryGuarantee.AT_LEAST_ONCE` (flushed on checkpoint, no transactions, no transactional-id prefix), and `isolation.level=read_uncommitted` on the source. Unaligned checkpoints stay on for exactly-once and are not enabled for at-least-once, which never waits on alignment. Every difference is an explicit branch on `exactly_once(args)`, so the exactly-once path reads as it did before and the existing structural tests in `tests/test_flink_parity.py` pass unmodified. Host-side readers take their isolation level from `vigil.delivery.consumer_isolation`, and a test holds the job's branches and that mapping in step.
**Alternatives:** a separate at-least-once job file (rejected: two copies of the scoring function would make "the same detector under two guarantees" a claim about two programs); weaken only the sink (rejected: at-least-once checkpointing is the half that lets restored *state* contain replayed records, which is a distinct and more damaging effect than a re-emitted output, and the experiment should be able to observe it); inject duplicates only synthetically and never weaken the job (rejected as the only source: synthetic re-sends are kept as the controlled condition, but a reviewer will ask whether real replay looks like the synthetic one, and only a real at-least-once run answers that).
**Consequences:** Measured on the real cluster (`experiments/pifa/results/delivery-crash.json`), a TaskManager SIGKILLed 15.0 s after a completed checkpoint, held down 60 s, under each mode on otherwise identical 96,000-reading runs: **exactly-once restored from checkpoint 2 and a `read_committed` reader saw 176 windows with 0 duplicates; at-least-once restored from checkpoint 2 and a `read_uncommitted` reader saw 184 records over the same 176 windows -- 8 duplicates, one slide boundary across all 8 channels, every one with an identical score.** The kill is timed rather than random (`vigil.pifa.delivery_check`): it waits until at least a slide plus the watermark delay has passed since the last checkpoint, so a boundary has certainly fired, and a run that cannot place the kill there reports itself untested. What this does not show: no duplicate carried a *different* score, so this run did not catch restored state contaminated by records that overtook a barrier -- possible under at-least-once checkpointing at parallelism 2, not observed at this load, and not claimed. One kill per mode. Exactly-once remains the only mode any correctness claim in this repository is about.

## ADR-055 - The PIFA track's library code lives in `vigil.pifa`; its runners live in `experiments/pifa/`
**Status:** accepted (PIFA Phase 1)
**Context:** The research build adds fault injectors, a replay producer, pipeline-state signals, an offline scorer, mitigation baselines, a completeness-aware scorer and metrics. The prompt suggested `experiments/pifa/` for most of it and `src/vigil/caas/` for the method. The repository's convention is an installed `vigil` package under `src/` with top-level scripts as thin entry points, and tests under `tests/` importing the package.
**Decision:** Importable, tested code goes in `src/vigil/pifa/` (injectors, replay, observation capture, signals, export, scoring adapters, mitigations, metrics) and `src/vigil/caas/` (the method). `experiments/pifa/` holds what is run rather than imported: entry-point scripts, YAML configs, SLURM scripts, the bench requirements file, results and the track's own README and EXPERIMENTS.md. Tests stay in `tests/`, prefixed `test_pifa_` and `test_caas_`, so "the suite passes" remains one number.
**Alternatives:** everything under `experiments/pifa/` (rejected: not importable without path manipulation, so the tests would either not exist or would import by file path, and the offline scorer on Explorer would need the same hack); a separate package (rejected: the injectors and the export reuse `vigil.readings`, `vigil.windows` and the detectors directly, and the z-score parity test is only meaningful if it scores with the same code the live path runs).
**Consequences:** The live detectors and the offline scorer share one implementation, which is what makes the parity test (live alerts vs offline alerts on identical input) a test of execution rather than of transcription. Cost: `vigil` grows a research subpackage that the platform itself never imports; nothing in `vigil.pifa` or `vigil.caas` is reachable from the default code paths, and nothing changes their behaviour.

## ADR-056 - Faults are injected at the producer as a send schedule, and the pipeline decides their fate
**Status:** accepted (PIFA Phase 2)
**Context:** The chaos suite proves the platform recovers from broken processes. The pipeline-fault experiments need something else: duplicates, late readings, stalls and lagging sources reaching a detector at a controlled rate, with ground truth for every reading touched, and with the real pipeline -- not a model of it -- deciding what happens to each one.
**Decision:** Every fault is a rewrite of an **emission schedule**: the readings to send and the virtual time each is sent (`vigil.pifa.injectors`). A clean schedule sends each reading at its event time; a duplicate is sent twice, `gap` apart; a late reading is sent a drawn delay later (fixed, uniform, exponential, lognormal or Pareto, clipped to bounds); a stalled source or partition holds its readings for a duration and releases them together; a lagging source sends everything late by a per-source constant; a recorded crash trace re-times readings and re-sends a span. The schedule is replayed into Kafka at a fixed speed and flows through the unmodified job; what the job did with each reading is read back from its own per-reading observations (ADR-057). Rates are **exact** (round(r * N) readings chosen without replacement) rather than Bernoulli. Each injector draws from its **own seeded stream** derived from the run seed, its position and its name, so adding a fault never moves another fault's targets. Ground truth goes to `faults.parquet` beside the run and **never into the stream**: the reading on the wire carries no label. Natural crash duplication is not injected at all -- it is produced by the pipeline under at-least-once (ADR-054) and measured from its output.
**Alternatives:** inject inside the Flink job (rejected: a fault-injecting operator would be part of the system being measured, and the experiment would only ever describe a pipeline that contains its own fault injector); inject after the pipeline, at the detector (rejected: that bypasses exactly what is under study -- whether the pipeline drops, partly includes or double-counts a late or duplicated reading); Bernoulli rates (rejected: sampling noise in the independent variable of every experiment); synthetic faults only (rejected as the only source: kept as the controlled condition, with recorded real crashes as the realism check, `vigil.pifa.traces`).
**Consequences:** Verified on the cluster: every one of 15,120 sends (14,400 readings plus 720 injected re-sends) came out of the job, each classified. The pipeline, not the injector, turned out to be the interesting variable -- of 720 readings delayed 7.0-26.4 s (p10-p90), 667 were fully included on the untuned 20x run because the operator's watermark trailed the data by far more than the delay (ADR-058) -- which is exactly why the fate is measured rather than assumed. Partition-scoped stalls rely on knowing where a channel lands; every run checks the predicted placement against the broker's per-partition counts and records a mismatch. Costs: the producer is one Python process, so at high rates it can fall behind its schedule -- measured as `max_behind_ms` on every run and reported as a note above one second; and producer-side injection cannot reproduce faults whose cause is inside the pipeline, such as a record overtaking a checkpoint barrier, which only real crashes can.

## ADR-057 - The detector's input is what a live reader downstream of the pipeline receives
**Status:** accepted (PIFA Phase 2)
**Context:** Stage 1 exports "exactly what detectors would see". Two places qualify. Vigil's own scoring runs inside the Flink job, where state is rolled back on a restore -- so an at-least-once replay does not double-count in the job's own state, and exactly-once costs it nothing in latency. A detector downstream of the pipeline, consuming its output topic, sees something different: under exactly-once a reading becomes readable only when its transaction commits, up to a checkpoint interval after processing, and under at-least-once a crash re-delivers what was flushed before it.
**Decision:** With `--observed-topic`, the job emits one observation per reading at the keyed operator -- processing time, watermark, what the windows did with the reading (`in`, `partial`, `dropped`, `side`, `refire`), restart attempt, subtask -- through a sink with the same delivery guarantee as the scores, so an observation is readable exactly when the state change it describes is committed. A **live** reader started before the replay consumes it with the mode's isolation level and stamps each record with when it became readable; **arrival order is consumption order** and arrival time is readability time. The operator's own time and order are kept on every row, so the in-pipeline view can be reconstructed from the same capture.
**Alternatives:** operator time only (rejected: hides the commit latency that is exactly-once's real cost to a downstream consumer, and hides at-least-once re-delivery entirely, since the restored state does not double-count); capture after the run (rejected, and it was the first version: the stamps are capture times, so an exactly-once outage or commit delay is invisible); tap the input topic (rejected: that is before the pipeline, so it measures the producer).
**Consequences:** Both deployment models are answerable from one capture, and the realistic crash traces are measured in the reader's terms: at speed 1, an at-least-once TaskManager kill was an outage of 77.7 s followed by 3.0 s of stream delivered twice (32 readings); the same kill under exactly-once was an outage of 93.2 s and no re-delivery (`experiments/pifa/traces/`). Costs: the observation stream doubles the job's output volume and runs in the Python worker, and a reading's readability stamp is only as fine as the reader's consume batch (about 100 ms).

## ADR-058 - Replay speed is a recorded parameter; the job's processing-time constants are divided by it, and every partition carries data
**Status:** accepted (PIFA Phase 2)
**Context:** Real-time replay is infeasible -- a 20,000-point series at one point a second is five and a half hours -- so Stage 1 replays faster than real time. The first runs at speed 20 used the job's live settings unchanged and measured what that does: the operator's watermark trailed the event-time frontier by a median **47.0 s** (p90 68.0 s) against a 5 s out-of-orderness bound, because every processing-time delay in the pipeline -- the 200 ms auto-watermark interval, PyFlink's 1 s bundle, the idleness timeout -- is twenty times longer in event time. A third of each run (5,079 of 15,120 readings) arrived before the operator had any watermark at all: eight channels hashed onto six partitions left three partitions empty, and an empty partition holds the watermark for the full 30 s idleness timeout, which is ten minutes of event time at speed 20. In the at-least-once crash run the watermark was never set for any reading. "Late" had come to mean "later than an artifact of the replay speed".
**Decision:** Three things together. (1) **Explicit, balanced partition placement** for replayed channels (round-robin over sorted channel names), so no partition is empty -- the live fleet has hundreds of channels and no empty partition, so an empty one is a property of the test, not of the system. Every run checks the placement against the broker's per-partition counts. (2) **Processing-time constants are divided by the replay speed**, each with a floor: idleness timeout (live 30 s, floor 500 ms), checkpoint interval (live 10 s, floor 500 ms), auto-watermark interval (200 ms, floor 5 ms) and PyFlink bundle time (1 s, floor 5 ms). The job takes the last two as new, unset-by-default flags, so a normal submission still runs on Flink's defaults. A floor that binds is written into the run's notes. (3) **Things that cannot be scaled stay unscaled and are named**: Flink's heartbeat timeout and restart time are cluster properties, so a TaskManager kill at speed S is S times longer in event time than live -- natural crash runs at speed above 1 are stress conditions, and realistic crash timing comes only from traces recorded at speed 1.
**Alternatives:** replay at speed 1 always (rejected: weeks of wall clock for the full matrix); keep the live settings and report the lag (rejected: every late/on-time classification would then depend on the replay speed rather than on the fault, which is what the first runs showed); simulate the pipeline instead of running it (rejected: the measurement is of the pipeline that exists); give each replayed channel its own partition (rejected: the partition count would then vary with the dataset, and partition-level behaviour such as idleness would vary with it).
**Consequences:** Measured on the same faulted schedule (`experiments/pifa/results/watermark-calibration.json`): median watermark lag **47.0 s untuned at speed 20, 8.0 s scaled at speed 20, 7.0 s scaled at speed 5, 7.0 s at speed 1 with live settings**; readings arriving before any watermark fell from 5,079 to 86. The readings the injector delayed (median delay 12.0 s) went from 76 of 720 behind the watermark to 590, and their fates at scaled speed 20 (371 in, 293 partly in, 39 dropped, 17 re-fired) are close to scaled speed 5 (366, 286, 38, 30) -- so with scaling the result depends on the fault rather than on the replay speed, to within run-to-run variation that has not yet been bounded. Costs: at speed 20 the checkpoint interval is exactly at its 500 ms floor, so faster replays would make commits relatively rarer than live; a 50 ms bundle costs throughput in the Python worker; and two runs of one schedule do not produce identical dispositions (scheduling is real), so conditions must be replicated rather than run once.

**Amendment, 2026-11-09 (architect): the replay producer's linger is scaled too.** B-12's
diagnosis (docs/PROGRESS.md, "Equivalence check (B-12)") audited every processing-time constant
and client setting on the replay path. One was missed above: the replay producer's `linger.ms`,
20 ms live (`vigil.ingest.publisher.LIVE_LINGER_MS`), was 20 ms at every speed, so at 20x a send
could wait 400 ms of event time before leaving the producer. It is now divided by the speed like
the rest (`producer_linger_ms` in `processing_time_settings`, floor 1 ms): 20 ms at 1x, unchanged,
4 ms at 5x, 1 ms at 20x. It is the producer's setting, not the job's, so no job flag changes. It
was not the cause of B-12's watermark gap: a uniform send delay moves the readings and the
watermark built from them together. That gap is a fixed wall-clock overhead at PyFlink's bundle
ends (about 8-14 ms), which no constant can scale, and is item (3)'s kind of unscalable cost.
Runs before this amendment (`55c6747`, `af8c945` and earlier) used 20 ms at every speed; at 1x
nothing differs.

## ADR-059 - The scoring job's default late handling re-scores closed windows; window-operator policies sit beside it
**Status:** accepted (PIFA Phase 2); its default superseded by ADR-061
**Context:** `docs/CORRECTNESS.md` section 3 said a late event is counted and dropped, never folded into a window that has already been scored. That is true of the Python windower. The first late-data run through the Flink job scored **8 already-scored windows a second time**, each with a different score, under exactly-once and with no crash. The cause is the job's timer bookkeeping: `next_window_timer` is cleared when a timer fires, so a late reading that arrives before the next in-order one registers a timer at a boundary the watermark has already passed; Flink fires it on the next watermark, and the window is scored again on whatever is still buffered and folded into the reference a second time. The section 3a parity measurement was on in-order data and could not have seen it.
**Decision:** Keep the original behaviour, named `buffer`, as the default, and add `--late-policy drop` and `side_output`, which follow Flink's window-operator semantics: a reading joins only windows the watermark has not closed (`closed_through` is the larger of the watermark and the channel's last fired window), is dropped or sent to the side output when it has none left, and the only timer it can register is the earliest open boundary -- so a closed window can never fire again. Every reading's fate is classified the same way under all three policies and reported in its observation. `tests/flink_job_harness.py` loads the job file itself under stand-in PyFlink modules and an emulated keyed timer service, so the re-fire, its absence under the window-operator policies, and window-by-window score parity with the Python detector are all tested on the job's own code.
**Alternatives:** fix the default silently (rejected: it changes what the platform computes without a decision, and erases a finding the research track exists to make); leave the hazard undocumented and run only `drop` (rejected for the same reason in the other direction); emulate Flink's real `WindowOperator` by rewriting the job onto the DataStream window API (rejected for now: a larger change to the component every correctness claim rests on, for semantics two flags already provide).
**Consequences:** Measured on one schedule under both policies at 20x untuned: `buffer` produced 9 `refire` dispositions and 8 duplicate score windows; `drop` produced none, and dropped or partly included the stalled readings that `buffer` had silently folded into late-firing windows. CORRECTNESS.md section 3 is scoped accordingly. The harness is explicitly not Flink -- no checkpoints, parallelism, bundling or network -- so it proves the job's logic under timer semantics and nothing about timing. Whether the platform's default changes is the architect's call (B-10).

## ADR-060 - A recorded crash replayed at the producer is an upstream crash, not this pipeline's
**Status:** accepted (PIFA Phase 2)
**Context:** The realistic traces (ADR-057) capture what a downstream reader saw when the job's TaskManager was killed at speed 1: at-least-once, an outage of 77.7 s and 3.0 s of stream delivered twice; exactly-once, an outage of 93.2 s and no re-delivery. The obvious way to replay one onto another dataset is at the producer -- hold the readings due during the outage, re-send the replay span, and send the result through the pipeline. Measured, that is not the same fault: replaying the at-least-once trace twice onto a 30-minute stream under `--late-policy drop` dropped **141** of 1,240 re-timed readings as late and partly included 60, while the real crashes it was recorded from made **no** reading late (0 behind the watermark in all three real crash runs). The difference is idleness: while the producer is silent the pipeline's partitions go idle, and when they resume together one partition's watermark can run ahead of another's burst. In a real crash the processor is down, the backlog waits in Kafka, and the restored source reads every partition from its checkpointed offset with no idleness involved.
**Decision:** Keep both, named for what they are. `TraceReplayInjector` (producer side) is **an upstream stage crashing with the recorded shape** -- a real and common fault in its own right, since readings often arrive from another streaming stage -- and the lateness it causes in this pipeline is part of what it measures. Replaying **this pipeline's own crash** onto another dataset is done after the pipeline, by applying the recorded shape to the reader's arrival sequence of a clean run; that transform belongs to the export layer and is built with it (PIFA Phase 5).
**Alternatives:** use the producer-side replay as "the crash" (rejected: it would attribute idleness-induced drops to a crash that does not cause them); kill the TaskManager for real in every condition (rejected as the only route: at replay speed the outage is many times its live length, ADR-058, so it is a stress test rather than a realistic one).
**Consequences:** The fault menu gains a distinction the paper can use -- an upstream crash and a pipeline crash look alike in the reader's duplicate count and differ in how many readings arrive behind the watermark. Cost: the reader-level replay does not exist yet, and until it does, "realistic pipeline crash" conditions cannot be run on any dataset other than the synthetic fleet it was recorded on.

## ADR-061 - `drop` is the scoring job's default; `rescore`, `drop` and `buffer` are three experiment conditions
**Status:** accepted (architect, B-10); supersedes ADR-059's choice of default
**Context:** ADR-059 found that the job's original late handling scores closed windows a second time, unflagged, and left the default unchanged for the architect. The architect's decision: make `drop` the platform default, and keep three late-handling behaviours as experiment conditions -- including a policy that re-scores *on purpose* -- so the paper can measure what each costs, missed anomalies under `drop` as well as duplicates under the re-score.
**Decision:** `--late-policy` takes four values. **`drop`** (the default) is Flink's window-operator semantics, unchanged from ADR-059. **`rescore`** is the original behaviour, renamed from `buffer` and kept byte-for-byte, re-fire hazard included. **`buffer`** is now late firing in the style of Flink's allowed lateness: a late reading joins its still-open windows as under `drop`, and every closed window it belongs to that ended less than `--allowed-lateness-ms` (default 30 s, one window) before the watermark is scored again with the reading included and emitted with a `revision` number. A revision is scored against the reference **as it stood when the window first fired** -- a snapshot taken then and kept only while the window is revisable -- so it equals the score the window would have had with the reading on time, wherever the reference has not since absorbed it; the late reading is then folded into the current reference once per revised window, as it would have been. `side_output` stays as `drop` with fully late readings marked. The three experiment conditions are `rescore`, `drop` and `buffer`; the experiments measure duplicates and their effect under `rescore`, revisions under `buffer`, and missed anomalies from dropped readings under `drop`.
**Alternatives:** keep the original default (rejected by the architect); make `buffer` the default (rejected: revisions are an output a consumer must understand -- `vigil.detectors.window_scores` now carries `revision` through so a reader can treat it as superseding -- and nothing downstream in the platform consumes them yet); re-score revisions against the current reference (rejected: the current reference has already absorbed the windows after the revised one, so the revision would be judged by a distribution the original window never saw); emit retractions as well as revisions (rejected for now: a revision number lets a reader take the latest score per window, which is all the experiments need, without a second record type).
**Consequences:** On in-order data the policy cannot matter, and the job-code harness shows it: window-by-window scores equal the Python detector's to within 1e-9 under `drop`, `rescore` and `buffer` alike, with no revision emitted. With a late reading, `buffer` emits one flagged revision per closed window inside the lateness, a second late reading raises the revision number, a window past the lateness is not revised, and the first revision equals exactly the score the window gets when the reading arrives on time. Only `rescore` produces unflagged duplicate scores. Every exactly-once statement in the docs is now scoped to delivery, with the re-score noted where it matters (README, CORRECTNESS, CHAOS, ARCHITECTURE, PROJECT_PLAN 5.5, the A2 story). Costs: late firing keeps the buffer for the allowed lateness beyond a window and one reference snapshot per revisable window, both bounded per channel; and the Phase 2 runs recorded under the name `buffer` were the policy now called `rescore` -- their result files keep the old name and PROGRESS says so.

## ADR-062 - TSB-AD-U is the primary dataset and TSB-AD-M the second, replayed on an index grid with the benchmark's own splits
**Status:** accepted (PIFA Phase 3)
**Context:** The research prompt names TSB-AD univariate and asks for a second widely used public benchmark. The platform already uses TSB-AD-M (ADR-013). TSB-AD-U is itself a curation of 23 source families, including NAB, UCR and Yahoo -- the benchmarks a second-dataset search would otherwise reach for -- so picking any of those as "second" would re-test series already in the first.
**Decision:** **TSB-AD-U is primary, TSB-AD-M is second.** TSB-AD-M is widely used, disjoint from TSB-AD-U in series, multivariate -- which is what lets per-source lag and device-level stalls be tested on public labelled data -- and already fetched and checksummed. Both are fetched by `scripts/fetch_tsb_ad.py --track {U,M}`, which also fetches **TSB-AD's own split lists**, pinned to the commit they were read from: U has Tuning (48) and Eva-Full (822), together all 870, plus a curated Eva of 350; M has Tuning (20) and Eva (180). Every hyperparameter chosen for the experiments is chosen on Tuning only. Loading (`vigil.pifa.datasets`) takes anomaly positions from the labels and never from the file name, keeps labels beside the stream as ranges (`labels.parquet`), puts every series on one event-time grid (point i of each at `t0 + i * interval`) so series replay concurrently as a fleet, makes a multivariate series one device with one channel per feature, and -- when `max_points` truncation cuts away every labelled point -- excludes the series and counts the exclusion rather than scoring a series with no positives.
**Alternatives:** NAB, UCR or Yahoo as the second dataset (rejected: all three are inside TSB-AD-U); SMD, MSL or SMAP (rejected: they are inside TSB-AD-M, so choosing one alone would be a subset of the second track rather than a second benchmark); invent timestamps from the file's index only when needed (rejected: one rule for every series keeps fault magnitudes comparable, and the interval is recorded); a random tuning split of our own (rejected: the benchmark publishes one, and using it means a reader can check that no tuning series was evaluated on).
**Consequences:** Inspected format, written into the module docstring rather than assumed: U is `Data,Label`, 1,000 to 900,000 points (median 11,361), all finite, no constant series; one series' file name contradicts its labels (`032_WSD_id_4`: name says first anomaly at 11,822 in a 10,686-point series; the labels put it at 4,272, inside the training span). Verified end to end: three U tuning series (8,499 readings) and two M tuning series at eight features (28,440 readings) went through the real job with 5 % late and 5 % duplicates, every send observed and no label on the wire. Costs: event time from index means a fault's millisecond size is relative to the chosen interval, so every run records it; and truncation biases a selection toward early-onset series, which the exclusion count makes visible rather than fixes (the same issue as G-11). Licensing for any redistribution of derived data is checked in PIFA Phase 12; Yahoo's terms in particular are restrictive.

## ADR-063 - Three input levels, built from the pipeline's own fired windows; which detector sees which
**Status:** accepted (PIFA Phase 4)
**Context:** A duplicate, a late reading and a stall reach a detector differently depending on what it scores: a point detector sees an extra point or a gap; a window detector sees a heavier mean, a thinner window or a second record for the same span; a sequence model sees a gap or a weighted bucket in the history it forecasts from. RQ2 asks which level is most affected, so the level has to be a run parameter. Window-level inputs could be reconstructed downstream from the per-reading observations and their dispositions, but that reconstruction would have to guess how an at-least-once restore rolled the job's state back and which windows it then re-fired -- exactly the behaviour under study.
**Decision:** The job gains a third opt-in output, `--windows-topic`: every window the operator fires -- a normal fire, a `rescore` re-fire, a `buffer` revision, and thin windows too small to score -- is emitted with its members, its kind and the in-job score, through the same delivery guarantee as everything else. It is the pipeline's own record of what its detector saw. The live reader consumes observations and windows **with one consumer**, so a single arrival index orders both. `vigil.pifa.inputs` builds the three levels causally from that order: **raw** is the readings the pipeline forwarded (dropped and side-output readings excluded, re-deliveries included); **aggregate** is each fired window's count, distinct points, sum, mean, spread and rate; **sequence** is, per window, the bucketed history strictly before it, assembled only from windows already delivered (per event time, the members the most recent covering window carried -- so a real duplicate inside a window is kept and overlapping windows are not counted three times), with missing buckets as NaN or carried forward. Which detector runs at which level: the **z-score at the aggregate level** (its live form -- window mean and dispersion -- so the offline score can be checked against the in-job one window by window); a **point z-score at the raw level** (the same rolling-reference statistic per reading), so RQ2 compares one statistic at two levels; **Chronos-Bolt tiny/small/base, TimesFM and MOMENT at the sequence level** (context -> forecast or reconstruction of the window).
**Alternatives:** reconstruct windows downstream from dispositions (rejected on the at-least-once argument above); emit only window aggregates from the job (rejected: a sequence context and any future aggregate would then need a job change each time, while members make every level derivable); foundation models at the raw level, one forward pass per reading (rejected on cost -- roughly thirty times the window level for 1 Hz data and a 30 s window -- and stated as an unexplored cell rather than implied); build sequence contexts from the per-reading stream (rejected: it would show the model readings the pipeline dropped, which no in-pipeline window ever contained).
**Consequences:** Verified on the cluster with three TSB-AD-U series under faults: under `drop`, 848 fired windows of which 833 scored, matching the 833 score records exactly; under `rescore`, 15 windows recorded as re-fires, matching the 15 re-fire dispositions; arrival indices dense and unique across both streams. Window members make duplicates visible at the aggregate level (a window of 31 members over 29 distinct event times). Costs: every reading's value travels in up to three window records, tripling the windows topic's volume relative to the readings; and the sequence level depends on the bucket width, which is set to the series interval and recorded.

## ADR-064 - Pipeline-state signals are causal functions of what a downstream reader received
**Status:** accepted (PIFA Phase 5)
**Context:** The completeness-aware scorer and the binary reconciliation gate both act on pipeline-state signals, and the research prompt's no-leakage rule says they may use only what the live pipeline could know. The obvious leak is to compute completeness from the injector's ground truth or from the full run in hindsight; a subtler one is to compute it from readings that arrived *after* the window being judged.
**Decision:** One tracker (`vigil.pifa.signals.PipelineStateTracker`) consumes the merged arrival order of readings and fired windows and emits, at each record's arrival, signals built only from records already received. Per reading: duplicate suspect (identity seen before), sequence gap before (the reconciliation ledger's `missing`, live), behind-watermark (the operator's own flag), watermark lag (the delivered event-time frontier minus the newest watermark reported by the *current* restart attempt), and recovery in progress (a newer attempt appeared and its watermark has not regained the pre-restart high). Per fired window: **expected** readings from reconciliation -- every sequence number seen with an event time in the span, plus skipped sequence numbers whose interpolated event times fall in it -- **observed** distinct event times among the members, **completeness** = observed/expected, duplicate suspects (repeated members plus re-delivered identities in the span), and late readings in the span. A test cuts random streams after an arbitrary record and requires every earlier signal to be unchanged.
**Alternatives:** expected count from the series' nominal cadence (rejected: it assumes the grid the detector is not told about, and a live feed's cadence varies -- the sequence is what the edge actually guarantees, ADR-011); charge a whole sequence gap to the window it borders (rejected: a stall straddling a window edge would make two windows look emptier than they are; interpolation splits it, exactly on a regular grid); recovery from a wall-clock timeout after a restart (rejected: how long recovery takes is what is being measured, and the watermark regaining its pre-restart point is a statement about the data); compute signals inside the Flink job (rejected for the experiments: the reader's view is the detector's view, ADR-057, and the job cannot see commit latency or re-delivery downstream of itself).
**Consequences:** On the smoke selection, the clean reference has completeness 1.0 on all 848 windows and no duplicate suspects; with 5 % duplicates and 5 % late readings, 240 windows are incomplete (completeness down to 0.9), 621 carry duplicate suspects and 541 have late readings in their span. The interpolation assumes event time rises with sequence on a channel, true of every replayed source here and stated in the module. Costs: expected counts can be low for the newest window of a channel when the reading after it has not yet arrived, which is bounded below by observed so completeness never exceeds 1.

## ADR-065 - The Stage-1 export contract, the clean reference, and what a repeat varies
**Status:** accepted (PIFA Phase 5)
**Context:** Stage 2 runs on Explorer without Kafka or Flink, so everything a detector, a mitigation or a metric needs has to be in the run directory, and nothing evaluation-only may be where a detector would read it.
**Decision:** A run directory holds `stream.parquet` (one row per delivered reading in arrival order: series, source, channel, sequence, event time, arrival time, operator time, value, window slot, disposition, attempt, watermark, delivery mode and the reading signals), `windows.parquet` (one row per fired window: members, kind, in-job score and the window signals), and beside them the evaluation-only `faults.parquet`, `labels.parquet` and `series.parquet`, plus `run_meta.json` (git SHA and dirty flag, a hash of the canonical condition config, seed, timestamps, library versions, hardware, SLURM ids when present). **Every data selection gets a clean reference run** -- exactly-once, no faults, the same late policy and replay speed -- named by a hash of its data and pipeline settings so all conditions on that data share it; pipeline-induced errors are measured against it and thresholds are calibrated on it. **Repeats share one fault plan by default** and differ only in the pipeline's own scheduling, which is the spread B-11 asks to see; `vary_plan` adds the injector's sampling for a condition that wants both. Each run anchors event time at its own start (Kafka judges retention on record timestamps), so runs are compared on offsets from `t0_ms`.
**Alternatives:** one Parquet file per run with readings and windows mixed (rejected: two record types with different columns); score-only exports (rejected: mitigations re-window from readings, so the readings are needed); a fixed `t0` shared by all runs (rejected: a long run would land outside Kafka's retention); a fresh fault plan per repeat by default (rejected as default: it conflates the pipeline's variability with the injector's, and the pilot's purpose is to measure the first).
**Consequences:** The scorer can run anywhere a Parquet reader exists. A run made from a dirty tree says so in `run_meta.json` (the Phase 5 smoke runs did), so pilot and full runs are made from a committed tree. Costs: a reference per data selection per repeat adds one pipeline run per selection, and comparing runs needs the offset step, which the scorer does once on load.

## ADR-066 - This pipeline's crash, replayed on what the reader received
**Status:** accepted (PIFA Phase 5); completes ADR-060; its replay-span rule superseded by ADR-077
**Context:** ADR-060 established that replaying a recorded crash at the producer models an *upstream* crash, and left the faithful replay of this pipeline's own crash to the export layer.
**Decision:** A `pipeline_crash` condition is derived from the clean reference run, never replayed through Flink: `traces.apply_pipeline_crash` takes the reference's delivered readings and windows and, at each crash point (converted from the trace's event-time milliseconds to the run's wall time by the replay speed), re-delivers the records of the replay span byte-identically after the outage, re-times the records due during the outage and catch-up into the catch-up window, marks every record from the crash on with the next restart attempt, and gives re-delivered copies no watermark, as a restored source has none. Arrival indices are reassigned. Ground truth is `pipeline_crash_duplicate` / `pipeline_crash_delay`.
**Alternatives:** kill the TaskManager in every crash condition (rejected: at replay speed the outage is many times its live length, ADR-058); use the producer-side replay (rejected by ADR-060's measurement).
**Consequences:** On the smoke selection the derived at-least-once crash re-delivered 51 readings, all flagged as duplicate suspects and as in recovery by the live signals, which were told nothing about the crash. Limitations, stated: the re-timed records keep the watermarks they had in the clean run, so recovery ends at the first of them, earlier than a real restore whose watermark climbs from nothing; and window contents are the clean run's, so a crash that would have changed what a window contained is not modelled.

## ADR-067 - The offline detectors, their one environment, and thresholds from the clean reference
**Status:** accepted (PIFA Phase 6)
**Context:** Stage 2 scores every exported run with the z-score and four foundation-model families on Explorer's V100s, in a conda environment that must not disturb the pinned QLoRA stack, and with thresholds that a fault can never move. The research prompt asks for pins verified to install together, and the obvious set does not: `momentfm` 0.1.4 pins transformers 4.33.3 and numpy 1.25.2 (no Python 3.12 wheels), and transformers 5.19 declares torch>=2.5 while calling `torch.accelerator`, which torch 2.5 does not have.
**Decision:** **Detectors** (`vigil.pifa.scoring.detectors`): the live z-score at the aggregate level, reusing `vigil.detectors.zscore` with the live parameters; a point z-score at the raw level; Chronos-Bolt tiny/small/base, TimesFM 2.5 (200M) and MOMENT-1-large at the sequence level, each scored as the largest residual over the window -- scaled by the model's 10th-90th quantile spread for Chronos and TimesFM, and by the context's spread for MOMENT, which reconstructs and gives no quantiles. TimesFM 2.5 is chosen over the package's newer 3.0 checkpoint as the established, published one. **One environment**, `~/vigilbench`, Python 3.12: torch 2.5.1 (cu121 on Explorer, the build the QLoRA run proved on its V100s), transformers held at 4.57.6, chronos-forecasting 2.3.2, timesfm 3.0.2, and `momentfm` 0.1.4 installed with `--no-deps` -- verified to load MOMENT-1-large and reconstruct correctly with the newer stack -- pinned in `experiments/pifa/requirements-bench.txt`. **Precision**: fp16 on CUDA for Chronos and MOMENT, fp32 for TimesFM, whose 2.5 torch implementation manages its own dtype; fp32 on CPU. **Thresholds** (`scoring/calibration.py`): per detector and series, the `q` quantile (default 0.99) of the series-level score -- the maximum over channels -- on the **clean reference run over the series' training span**, which TSB-AD sets aside as normal; no label is read, faulted runs reuse the reference's threshold, and a series whose training span holds too few scored windows falls back to the whole reference and says so. **Resumption** is per (run, series, detector, mitigation), with a marker holding a hash of everything that determined the unit.
**Alternatives:** a second environment for MOMENT on Python 3.11 with its own pins (rejected once `--no-deps` was verified to run: one environment means one set of numerics for every model); torch 2.6+ to admit transformers 5.x (rejected: an unproven build on Explorer's Volta cards for nothing the experiments need); label-tuned "oracle" thresholds on the reference (rejected as the default: they read labels, flatter every detector equally, and are not what a deployed detector would have -- kept available as a reported sensitivity); per-channel thresholds for multivariate series (rejected: the benchmark's own fold is the series-level maximum, `benchmark.py`).
**Consequences:** Verified, not assumed: the offline z-score reproduces the job's own window scores to within **7.1e-15** on 833 windows of a clean reference run and 832 of a faulted one, and to 1e-9 on the job's code under the harness. Every foundation model scored real exported windows on CPU (per window: Chronos-Bolt tiny 18.7 ms, small 19.2, base 32.6, TimesFM 59.8, MOMENT-1-large 142) with about 98 % of windows scored, the rest too early to have context; and on a CUDA GPU in fp16 the scores matched fp32 CPU to a median relative difference of at most 0.05 % with rank correlation of at least 0.99999 and no NaN. Limits, stated: the fp16 check ran on a consumer Ampere card, not on a Volta V100, so the V100 path itself has not run; TimesFM's quantile channel order (mean, then 10th to 90th) was checked to be monotone rather than taken from documentation; and a 0.99 quantile over a short training span is close to its maximum, which makes thresholds conservative on short series.

## ADR-068 - The captured streams use one partition, because unkeyed sinks reorder a channel
**Status:** accepted (PIFA Phase 6); corrects the Phase 2-5 capture
**Context:** The first parity check between the offline z-score and the job's own scores failed on a clean run -- 506 windows off by up to 0.27 -- and passed exactly on a faulted one. The cause was ordering, not arithmetic: the job's observation and window sinks write records with no key, Kafka's default partitioner spreads them across the topic's six partitions, and a reader merging partitions received each channel's windows out of the order they fired (two inversions per channel). Every stateful detector downstream then replays a different history, and the per-channel signals (sequence gaps, duplicate suspects) can be distorted the same way. PyFlink 1.20's record-serialization builder exposes no partitioner to fix it at the sink.
**Decision:** The observed and windows topics are created with **one partition**. A producer's records keep their order within a partition, and all of a channel's records come from one sink subtask, so each channel arrives in emission order. Every run now checks that each channel's normal fires reached the reader in firing order within a restart attempt and writes a note if any did not. The platform's own scores topic is unchanged.
**Alternatives:** key the records by channel (rejected: PyFlink's key serializer serializes the whole element, and a whole-JSON key spreads records exactly as no key does); reach the Java builder through py4j to set Flink's fixed partitioner (rejected: depends on PyFlink internals for something a topic setting achieves); re-sort by event time at the reader (rejected: it would erase exactly the reordering a late reading or a crash produces, which is what is under study).
**Consequences:** After the change, parity is exact on both runs (7.1e-15 and 5.8e-15) and the order check is clean. Costs: one partition caps the captured streams' throughput at one partition's, ample at laptop scale; and the Phase 2-5 exports were captured with the defect -- their summaries are plumbing checks and are not re-used as results (G-23).

## ADR-069 - The baseline mitigations, reader-side, on the pipeline's own clock
**Status:** accepted (PIFA Phase 7)
**Context:** RQ3 asks whether the standard fixes remove pipeline-induced errors and at what cost. They have to be wrappers usable with any detector, they may use only live-available information, and their costs -- detection delay, dropped legitimate data, suppressed real alerts -- have to be measurable afterwards. Dedup was decided by the architect as three variants (B-8).
**Decision:** `vigil.pifa.mitigations`. **none**: the pipeline's windows as delivered. **gate**: the pipeline's windows, with alerts suppressed when completeness < 1, any duplicate suspect, or recovery in progress (each threshold configurable); scores and detector state untouched. Everything else **re-windows at the reader** from every reading the pipeline delivered downstream (its per-reading output carries late ones, as a side output would), with the job's geometry and **the pipeline's own watermark as the clock**, so "on time" means what it means to the job: **dedup-perfect** (identities remembered forever), **dedup-ttl** (identities forgotten `ttl_ms` of event time after first seen), **dedup-content** (no ids: a repeated (channel, value) within `horizon_ms` is dropped), **allowed-lateness** (fire on time, re-fire as a flagged revision for each late reading within `lateness_ms`), **fixed-delay** (score once, `delay_ms` of event time past the window's end), and **reader-windows**, the reader-side windower with nothing else, as the control that separates each baseline's effect from the windower's. A window a reading never reached is closed once the watermark passes the point it would have stopped accepting readings. Only first firings update detector state; a revision re-scores a window already folded in. Point detectors see the filtered readings as they arrive -- they have no window to delay or hold open. Every unit records `decision_event_ms`, the delivered event-time frontier when its score became available, and each deduplicator writes what it removed to an evaluation-only sidecar.
**Alternatives:** allowed lateness and delay inside the Flink job only (rejected as the only form: `buffer` is that, ADR-061, and stays a pipeline condition, but RQ3 needs the fixes as wrappers over any detector on the same delivered stream); a wall-clock evaluation delay (rejected: at replay speed a wall delay is a different event-time delay per run, ADR-058); content dedup keyed on (channel, event time, value) (rejected: with a timestamp in the key it is ID dedup again, and the point of the variant is the source with neither ids nor reliable timestamps); updating detector state on revisions (rejected: a window's readings would be counted once per revision).
**Consequences:** On the smoke run with z-score (plumbing, one run, no repeats -- not a result): dedup-perfect and dedup-ttl each removed exactly the 425 injected re-sends; **dedup-content removed 3,499 of 8,924 readings**, because NAB's values are quantised and repeat within 30 s -- the B-8 hazard, now measured per run through the sidecar; the gate suppressed 688 of 848 windows, since at 5 % duplicates and 5 % late almost no 30-reading window is clean; allowed lateness added 397 revisions. Costs: the reader-side windower is a second implementation of windowing, which is why `reader-windows` exists as a control; and the gate's thresholds are a choice the sensitivity runs must vary rather than a fixed property.

## ADR-070 - Completeness-aware anomaly scoring: three components, one wrapper, live signals only
**Status:** accepted (PIFA Phase 8); amended 2026-11-09
**Context:** The method the paper proposes. It has to wrap any detector, use only live-available pipeline-state signals (ADR-064), have each component switchable for ablation, and be simple enough that every decision it makes can be explained in a sentence. Its first component is borrowed from the Dataflow model's early/on-time/late triggers (Akidau et al., VLDB 2015) and is cited as such.
**Decision:** `src/vigil/caas/`. Windows are formed at the reader with a revision horizon (`horizon_ms`, default 30 s): each window is scored when it fires on time and re-scored whenever a late reading inside the horizon reaches it, and an `expire` marker records when it can no longer change. **Component 1 (provisional/confirm/retract)**: an alert on a window that is incomplete (completeness below `confirm_completeness`, default 1.0) or duplicate-suspect is raised as `provisional`; the version that completes the window settles it, `confirm` if it still clears its threshold and `retract` if not; a window that never completes is settled at its expiry against its last version, and one still open when the stream ends stays provisional and is counted as unsettled. **Component 2 (adaptive threshold)**: tau_eff = tau * (1 + kappa * u) with u = w_missing * (1 - completeness) + w_duplicate * duplicates/observed + w_late * late/expected (defaults kappa 1, weights 1, 1, 0.5) -- linear in each term so the effect of each is readable, zero for a complete clean window so the clean operating point is the calibrated one. **Component 3 (state protection)**: a window updates detector state only when its completeness reaches `protect_completeness` (default 1.0) -- at first firing if already complete, otherwise at the revision that completes it -- and with its members de-duplicated by event time; one that never completes never updates it. Components 1 and 2 are a causal alert process over the scored versions (`caas.alerts`); component 3 is the update gate during scoring (`caas.scoring`), so configurations differing only in components 1 and 2 share one scoring run.
**Alternatives:** suppress alerts on incomplete windows (rejected: that is the binary gate, a baseline -- the measured gate silenced 688 of 848 windows on the smoke run); multiplicative or learned uncertainty forms (rejected for the default: a learned form needs labelled faulted data, which the no-leakage rule forbids, and a product of terms hides which signal moved the threshold); de-duplicate the scoring input as well (rejected: that is the dedup baseline, and CAAS is meant to be compared with it, not to contain it); protect state by skipping incomplete windows forever (rejected: the reconciled version carries information, and folding it once complete is what "update once reconciled" asks).
**Consequences:** Pinned by hand-built tests per component and by two structural ones: every decision depends only on versions already arrived, and with all three components off CAAS's scores are exactly the `reader-windows` baseline's. On the smoke run (one run, no labels, not a result) the eight ablation settings produce visibly different alert sequences, and protection changes them on its own (with everything else off, 152 alerts against 154). Costs: a horizon is a delay for every window that is incomplete at first firing -- which is what the Pareto analysis against the fixed-delay sweep exists to price -- and the uncertainty weights are choices the sensitivity sweep varies rather than truths.

## ADR-071 - CAAS hyperparameters are chosen on TSB-AD's Tuning split by a rule fixed now
**Status:** accepted (PIFA Phase 8); amended 2026-11-09
**Context:** The research prompt asks for a sensitivity sweep with tuning on a held-out split only. The danger is the familiar one in this repository (B-6, ADR-053): a knob tuned until the headline number looks good, on the data the headline is reported on.
**Decision:** **Split**: TSB-AD's own lists (ADR-062). CAAS settings are swept only on Stage-1 runs built from the **Tuning** split (48 TSB-AD-U series, 20 TSB-AD-M); the chosen setting is frozen, recorded with its commit, and only then applied to runs built from **Eva**. **Grid**: one setting at a time around the defaults (`configs/sensitivity.yaml`, 13 settings), because a full factorial would be 72 per detector per run and most of its cells could only be told apart by noise. **Selection rule, fixed before any sweep runs**: choose the setting with the fewest pipeline-induced errors -- pipeline-induced false alarms plus pipeline-induced missed anomalies, summed over the Tuning runs (definitions in `experiments/pifa/METRICS.md`) -- and among settings whose error counts' bootstrap 95 % intervals overlap the best one's, the one with the smallest median time to a confirmed alert. The defaults stay unless a setting beats them by that rule. The whole sensitivity table is reported beside the chosen setting.
**Alternatives:** a random split of our own (rejected: the benchmark publishes one, and using it lets a reader check no tuning series was evaluated on); cross-validation over Eva (rejected: every Eva series would then have influenced the setting used on it); tune on the faulted runs' labels directly (rejected: that is tuning on the test data); choose by VUS-PR (rejected as the primary criterion: it is threshold-free, so it cannot see the alert-level behaviour CAAS changes -- it is reported, not optimised).
**Consequences:** The headline CAAS result is computed with settings that never saw an Eva series, and a reader can reproduce the choice from the sensitivity table and this rule. Costs: Tuning is small (48 + 20 series), so the chosen setting is noisier than one chosen on more data -- which is why the defaults are kept unless clearly beaten -- and a second dataset's Tuning split may favour a different setting, in which case both are reported rather than one picked.

**Amendment (architect, 2026-11-09, before any sweep scoring).** The rule's text above is unchanged. What changed since it was written, and the readings it now runs under:
- **Detectors:** `zscore`, `zscore-point` and `chronos-bolt-tiny`, MATRIX v2's three (ADR-083). The old `configs/sensitivity.yaml` named `chronos-bolt-small` and predated the matrix format; it is rewritten (`configs/sensitivity.yaml`).
- **Defaults swept around:** window `caas-PASK`, with v2-A on since its fresh test (ADR-084, `df84516`) and v2-C off; point `caas-pt-PS`, with P1 and P3 on and P2 off (ADR-082).
- **One setting per input level.** Window = zscore and chronos-bolt-tiny, errors summed over both; point = zscore-point. `horizon_ms` is one field in `CAASConfig`, but the matrix lists mitigations per level, so the two choices can differ.
- **"The Tuning runs"** = all 8 caas_v2_val conditions at `45525bc`: clean-eo, dup5, late10, stall5, stall10, and the 15, 30 and 120 s stall10 runs, on the 24 TSB-AD-U Tuning series that pass the pilot's rule. No new pipeline run. TSB-AD-M is not in MATRIX v2 and is not swept.
- **Grid:** the same five settings and values as before (`kappa`, `confirm_completeness`, `horizon_ms`, `protect_completeness`, `w_late`), so 13 window settings. At point level only `horizon_ms` is live. Every other row changes nothing the point path reads with P2 off (`CAASConfig.point_reads`), and is labelled **"no effect"**, reported, never chosen.
- **Excluded:** `cadence_k` and `cadence_max_cv`. They were fixed before any code, and ADR-084 relies on "A has no tuned parameters"; sweeping them now would make them tuned after that fresh test.
- **Tie-break, decided by the architect:** "the default is kept whenever its error CI overlaps the best setting's; median time-to-confirm only ranks non-defaults." When the default's interval does not overlap the best's, the setting chosen is the one with the smallest median time to a confirmed alert among those whose intervals overlap the best's.
- **How the numbers are computed** (`vigil.pifa.analysis.sensitivity_table`):
  - errors are pipeline-induced false alarms plus misses, summed per series over the 8 runs (and the level's detectors);
  - the interval is a percentile bootstrap over the 24 series (2,000 resamples, seed 0), scaled to the total;
  - the median time to confirm is the median, over (run, detector, series) cells, of each cell's median;
  - a setting missing any of its level's cells is "incomplete" and not eligible.
- **Output:** `results/sensitivity/sensitivity.csv` (`analyze.out`), never `results/caas_v2_val/`, whose committed tables the sweep shares runs with.
- **Related, same day, a different test:** B-12's margin floors (1 for a count, 1 pp for `completeness_mean`, none for the watermark lag) are `837dc37`, in EXPERIMENTS.md section 6. They are not part of this rule.

## ADR-072 - VUS-PR comes back as TSB-AD's own code, vendored unchanged and verified against it
**Status:** accepted (architect, B-7); supersedes ADR-023 for the PIFA track
**Context:** ADR-023 dropped VUS-PR because the repository's own shortcut scored a perfect detector 0.48. The paper needs VUS-PR to be comparable with TSB-AD, the benchmark's recommended metric, and the architect decided to vendor TSB-AD's reference implementation behind ADR-023's known-answer test.
**Decision:** `src/vigil/pifa/vendor/tsb_ad_vus.py`, from TSB-AD commit `ed74348e`, Apache-2.0 with the licence beside it: `generate_curve` and the four `basic_metricor` methods VUS-PR uses, copied unchanged, and `find_length_rank`, the period estimate TSB-AD uses as VUS's sliding window. The only substitutions are a NumPy autocorrelation and local-maximum test in place of statsmodels' and scipy's, so the metrics need neither; they are named in the file's header. The sliding window per series is TSB-AD's period estimate on the clean reference's first channel.
**Alternatives:** depend on the `TSB_AD` package (rejected: it targets Python 3.11 and drags its detector stack along, ADR-013's environment note); repair the homemade version (rejected by the architect's decision and by ADR-023's own lesson -- a half-right VUS is the risk); report AUC-PR only (rejected: not comparable with the benchmark's literature).
**Consequences:** Verified, not assumed (`experiments/pifa/check_vendored_vus.py`, run against TSB-AD's original files in a throwaway environment with statsmodels and scikit-learn): the period estimate matched the original on **all 870** TSB-AD-U series, and VUS-PR matched on **60 of 60** cases, maximum difference **0.0**. ADR-023's known-answer test passes: a perfect detector scores exactly 1.0, a monotone rescaling of it too, random scores about 0.07. Costs: the vendored code is TSB-AD's at one commit and will not follow upstream fixes unless re-vendored and re-checked; and the platform's own benchmark (`benchmark.py`) keeps ADR-023's metric list -- the supersession is scoped to the PIFA track.

## ADR-073 - Pipeline-induced errors are measured against the clean reference, per incident, on event-time offsets
**Status:** accepted (PIFA Phase 10); `experiments/pifa/METRICS.md` is the specification
**Context:** RQ1 asks which errors the pipeline causes, not which errors a detector makes. A false alarm the detector would have raised on clean data is not the pipeline's fault, and a miss the detector would have made anyway is not either. The metrics also have to price mitigations (delay, suppressed anomalies, dropped data) and CAAS's two-stage alerts, without letting a chatty detector inflate its counts.
**Decision:** Every faulted run is compared with its clean reference **under the same detector, mitigation setting and threshold**, on event-time offsets from each run's `t0_ms`. Alerts are merged into **incidents** (overlapping or at most one slide apart, ADR-016). A **pipeline-induced false alarm** is a faulted-run incident touching no labelled anomaly (30 s tolerance) and no reference incident; a **pipeline-induced miss** is an anomaly the reference caught and the faulted run did not, split inside/outside faults by fault ground truth within one window. Their sum is the error CAAS is tuned to minimise (ADR-071). Costs are reported beside it: suppressed true anomalies, anomalies lost against `none` (a lower bound from counts), version and incident flapping, CAAS retractions and unsettled provisionals, and two delays -- to the first alert (provisional counts) and to a confirmed one -- measured on the delivered event-time frontier so the replay speed does not enter. VUS-PR and AUC-PR come from point scores (largest covering window's final version; CAAS's adaptive scale divided out). Statistics: bootstrap intervals over series, paired sign-flip tests with Holm correction, the across-repeat spread, and the Pareto front of errors against delay.
**Alternatives:** compare faulted runs with the labels only (rejected: it measures detector error, of which pipeline error is a part, and could not say which part); count alerting windows rather than incidents (rejected: ADR-016's argument -- an operator is paged once); measure delay in wall time (rejected: replay speed would enter it, ADR-058); one pooled test over all series and conditions (rejected: series are the unit of independence here, and conditions are separate questions).
**Consequences:** Pinned by hand-built tests per definition (a reference false alarm is not pipeline-induced, a reference miss is not either, recovery is not subtracted, delays run from the anomaly's start to the decision frontier, VUS-PR's known answers). On the smoke run (3 series, one repeat -- plumbing, not a result) the whole chain runs from Parquet to tables and figures. Costs: everything depends on a clean reference run per data selection and per repeat; "anomalies lost against none" can under-count; and a tolerance of one window is a choice the conclusions' sensitivity to it should be reported against.

## ADR-074 - Experiment matrices, and the pilot's design
**Status:** accepted (PIFA Phase 11)
**Context:** The pilot is 35 Stage-1 runs and 21 scoring tasks, the equivalence check 22 runs, and the full matrix will be hundreds; running `run_stage1.py` per condition by hand does not scale and would leave no record of what a matrix was. The research prompt specifies the pilot as duplicates only, rates 0 and 5 %, both delivery modes, z-score and Chronos-Bolt-tiny, raw and aggregate input, mitigations none, dedup, the gate and CAAS, about ten TSB-AD series. One part of that cannot be taken literally: with no crash the two delivery modes deliver the same stream (ADR-054: exactly-once does not remove a producer's re-send, which is a distinct record), so a delivery-mode axis over producer-side duplicates alone would measure nothing.
**Decision:** A matrix is one YAML file (`vigil.pifa.matrix`): named data selections, named fault sets (a template with `rates` expands into one set per rate; a set can pin a pipeline setting it only makes sense with), and grid blocks, each a cartesian product. A condition is named by its data, fault label and every pipeline value its block varies. Stage-2 tasks are detector x mitigation x shard numbered detector-major, so one SLURM array index names one task. Each matrix has its own `runs/`, `scores/` and `results/` directory; every step resumes; a run whose recorded config hash no longer matches the matrix is refused, not overwritten; Stage 1 refuses a tree with uncommitted changes to tracked files (ADR-065). **The pilot**: ten Tuning series chosen by a rule (one per family, first anomaly after the training span and inside the 6,000-point cut -- exactly ten families qualify); conditions `clean` and `dup5` crossed with both delivery modes, plus `crash-eo` and `crash-alo` -- this pipeline's recorded crash replayed on the reference (ADR-066), which is where the delivery mode bites: at-least-once re-delivers 3.0 s of readings, exactly-once none; z-score at two levels and Chronos-Bolt-tiny; the three dedups (B-8), the gate, CAAS and the reader-side windower as their control. `clean-eo` is configured exactly like the reference but is a separate run, so its "pipeline-induced" errors are scheduling noise alone: **the floor** every condition is tested against, with the decision rule for "the effect is real" written into EXPERIMENTS.md before the runs. **The equivalence check** uses one clean reference per speed from the first repeat, and calibrates both speeds' thresholds on the 1x one.
**Alternatives:** one config file per condition (rejected: a matrix is the unit a reader checks); run the pilot on Eva (rejected: ADR-071 keeps every look at results on Tuning, and the pilot is a look); hand-picked series (rejected: the rule is checkable and picked them anyway); real TaskManager kills for the delivery-mode axis (rejected: at 20x the outage is twenty times its live length in event time, ADR-058, a stress condition rather than this pipeline's crash); the reference itself as the floor (rejected: it is the comparison point, so its own pipeline-induced errors are zero by construction and say nothing about noise); per-speed thresholds in the equivalence check (rejected: they would mix the calibration's variability into a test of the stream's); a reference per repeat there (rejected: 2.5 more hours at 1x for thresholds the protocol takes from one).
**Consequences:** `run_matrix.py plan` prints conditions, run counts, an upper bound on pipeline time (pilot 2.4 h, equivalence 6.0 h) and the task list. Costs: the pilot is on Tuning, so it cannot double as an evaluation; its TTL (60 s) covers every injected re-send, so `dedup-ttl` equals `dedup-perfect` there by construction -- a check, not a finding; and with ten series the floor comparison has low power, so a pilot that misses the bar reports "not detected at this size".

## ADR-075 - Every pipeline run starts on a fresh TaskManager, and a run that lost records fails
**Status:** accepted (PIFA Phase 11); found by the first pilot attempt; extended by ADR-076
**Context:** The first pilot attempt ran seven jobs back to back on one TaskManager; the eighth never processed a record. PyFlink's Beam runner leaks direct memory in the TaskManager with every cancelled job -- its gRPC servers fail to close ("call already closed") -- until the Python harness cannot start, the TaskManager dies with `OutOfMemoryError: Cannot reserve ... direct buffer memory` (299.9 of 300.6 MB), and the job sits in RESTARTING. Worse, the runner did not notice: it waited out the drain, exported zero readings and wrote `run_meta.json` as if the run had succeeded, so the resumable matrix would have skipped it forever and the analysis would have read an empty run.
**Decision:** `flink_cluster.fresh_taskmanager` stops the TaskManager gracefully, waits until the JobManager no longer lists it, starts a new one and waits for its slots; `run_through_pipeline` calls it before every run (`fresh_taskmanager`, default on). After the run, **fewer observations than sends** -- every send is observed whatever its disposition, a dropped reading as dropped -- or, with no kill configured, a job that is not RUNNING at the end or was restored, raises `PipelineRunIncomplete` before any export or `run_meta.json` is written, so the matrix redoes the run instead of trusting it. `run_meta.json` now takes the commit and dirty flag when a run starts rather than when it is written. Resuming (`vigil.pifa.matrix.run_is_done`) treats a run with no readable `run_meta.json`, or one recording zero delivered readings, as not done, so an empty run made before this check existed is redone rather than skipped.
**Alternatives:** raise the TaskManager's direct-memory limit (rejected: it postpones the failure, and runs would still differ by how much leak they inherited); restart every N runs (rejected for the same reason: a run's position in the queue would be part of its condition); keep the warm TaskManager and only add the completeness check (rejected: it would turn silent failures into loud ones every eighth run, and leave run-to-run differences from accumulated state in the very spread B-11 asks to measure).
**Consequences:** About 5 s per run, measured. Every run, repeat and condition starts from the same TaskManager state, which makes the repeats' spread the pipeline's scheduling and not its history. The first pilot attempt is discarded whole: its seven complete runs were made on a TaskManager that grew warmer with each job, and mixing them with runs under this protocol would put two protocols in one comparison (G-24). The integration tests that drive the pipeline restart the TaskManager too.

## ADR-076 - A run's topics are created empty and proven so, kept when it fails; post-run probes outlast a lost broker; completeness is two-sided
**Status:** accepted (architect, PIFA Phase 11); extends ADR-075; found by the second pilot attempt
**Context:** At 23:56:15 UTC on 2026-10-12 the pilot's run 31 (`u10-clean-alo-r4`) lost every broker connection during its post-run drain probe and the runner exited (G-26). The pipeline had finished: the run's topics held all 52,874 observations. Resuming as documented would have redone the run on those same topics -- `create_topics` accepted a topic that already existed, and the job's source and the live reader both start from the earliest offset -- so the redo would have read about twice its sends, and ADR-075's check, which fails only on *fewer* observations than sends, would have passed it (G-25, G-27). The designed failure path had the same gap: `PipelineRunIncomplete` was raised before the run's topics were deleted. The leftover topics were deleted by hand before resuming, and the redo observed exactly its 52,874 sends.
**Decision:** Three changes, each with its own tests. (1) **Topics.** `kafka_topics.recreate_topics` deletes any of a run's topics that already exist, waits up to 60 s until the broker no longer lists them and raises `RunTopicsError` if it still does, creates them -- an "already exists" answer is waited out only while a deletion finishes and never taken as a topic to reuse -- and, before the job is submitted, requires every partition's end offset to be 0. A failed run **keeps** its topics, because they are the evidence, and its exception carries a note naming each with its record count (`add_note`, so it is in the traceback); topics are deleted on success only. (2) **Probes.** Every post-run broker probe -- the drain probe, the score tally and both partition counts -- goes through one wrapper that retries `_ALL_BROKERS_DOWN`, `_TRANSPORT` and `_TIMED_OUT` up to 3 tries 20 s apart and then raises `PipelineRunIncomplete`; any other Kafka error is raised at once. Every probe is a read repeated from scratch, so a retry cannot double-count. The score tally now raises on a real consumer error (an end-of-partition event is normal) and on a client-level `_ALL_BROKERS_DOWN`, which otherwise reaches it only as silence that its idle exit would take for the end of the topic. (3) **Completeness.** With no kill configured, more observations than sends also fails the run: nothing re-delivers without a kill, so the extra records came from outside the run.
**Alternatives:** a fresh topic name per attempt (rejected: a failed attempt's topics would accumulate unbounded, and naming topics by run id keeps the kept evidence findable by the run it belongs to); delete topics on failure as well (rejected by the architect: the topics are what explains the failure, and the start-of-run deletion already protects the next attempt); retry without a bound (rejected: an outage that lasts would hang the matrix silently instead of failing it); answer a lost broker by redoing the whole run (rejected as the first response: the redo costs about six minutes for a drop that lasted seconds -- it remains what happens once the budget is spent); require observations to equal sends in kill runs too (rejected: at-least-once kill runs re-deliver by design, which is the phenomenon under study).
**Consequences:** A redo can no longer read a failed attempt's records: the recreation removes them, the end-offset check proves the new topics empty, and without a kill the two-sided check would catch a contamination even if both were skipped. With a kill, more observations than sends is allowed, so there the recreation is the only guard (G-27). Costs: up to about a minute of extra waiting per probe on a lost broker before a run fails; one metadata round trip and an offset probe per topic at the start of each run, well under a second. The 35 pilot runs were all made before this change; every one observed exactly its sends, so none read a leftover.

## ADR-077 - A recorded crash's replay span is applied in event time, per channel; windows by the job's firing watermark
**Status:** accepted (architect, PIFA Phase 11); supersedes ADR-066's replay-span rule and keeps the rest of ADR-066
**Context:** ADR-066 re-delivered every record the clean reference's reader received in [A - R, A), with R the trace's 3.0 s replay span converted to wall time by the replay speed: 150 ms at 20x. The reference is exactly-once, and an exactly-once reader receives records only when a transaction commits -- on `reference-3e2101c01b-r0`, 614 distinct arrival stamps for 52,874 readings, a median 530 ms apart (p10 427, p90 552), about 90 readings per commit. A 150 ms window therefore holds either nothing or a whole commit: over 2,000 random crash points it held any reading 32.5 % of the time on that reference and 24.6 % on the discarded attempt's. The dose was decided by where the crash fell between commits. Measured on the pilot's crash-alo runs, three crashes each: **0, 0, 0, 90 and 203** re-delivered readings for repeats 0 to 4, and **390** on the discarded attempt's repeat 0, against the 40 per run's crash the recording describes (below). On the at-least-once clean run, whose reader receives a batch every ~110 ms, the same 150 ms window held 26 readings at the median: the defect is applying an at-least-once shape to a commit-batched timeline, not the shape.
**Decision:** R is applied in **event time, per channel**. At a crash point A, a channel's re-delivered readings are those delivered before A whose event time lies in the **closed** span [f - R, f] below that channel's delivered event-time frontier f. Closed, because `measure_crash` measures R from the first re-delivered reading to the last: the recorded crash re-delivered 32 readings over 8 channels, 4 per channel spanning 3.0 s at a 1 s interval, so the dose is 4 per channel -- 40 per crash on the pilot's 10 channels. Event time is the faithful unit because the trace was recorded at speed 1 (ADR-058): its 3.0 s is a stretch of stream, the same stretch at any replay speed, while its wall-time image depends on how the clean run's delivery happened to be batched. **Windows** are re-delivered if the job fired them while processing that span: the channel's windows delivered before A whose firing watermark is **strictly greater** than the watermark the span's earliest reading was processed under. A trace whose crash re-delivered nothing (`replayed_readings` 0, the exactly-once trace) re-delivers nothing, and a copy re-delivered by one crash is never re-delivered by a later one. Outage, catch-up, restart attempts and watermark-less copies are ADR-066's, unchanged.
**Alternatives:** the half-open span (f - R, f] (rejected: 3 per channel, one reading per channel fewer than the recording); derive the crash from the same repeat's at-least-once clean run, whose delivery is continuous (rejected: crash-eo and crash-alo would start from different runs, mixing that run's scheduling noise into the delivery-mode comparison); keep the wall-time rule and report the dose (rejected: the contrast the crash conditions exist for, ADR-074, would be present in some repeats and absent in others); windows by **arrival order** after the span's first reading (rejected by measurement: on `reference-3e2101c01b-r0` over 1,000 random crash points it agreed with the watermark rule at 400 of them, 40.0 %, and on 6,580 of 10,000 channel-crash pairs -- observations and windows arrive on two topics and the reader's consume batching interleaves them, so a window can arrive after a reading it was fired 2 s of watermark before); windows with firing watermark **at or after** the reading's (rejected by measurement: in 4,355 of 10,000 pairs a window fired at exactly that watermark, and all 4,397 such windows have an operator time at or before the reading's -- they fired on the watermark advance before it was processed; the strict rule matched the job's own processing clock on 10,000 of 10,000 pairs and 1,000 of 1,000 crash points, with no ties).
**Consequences:** On that reference every channel re-delivers exactly 4 readings at every one of the 10,000 channel-crash pairs, and windows per channel per crash are 0 in 70.4 % of pairs, 1 in 18.3 %, 2 in 3.4 % and 3 in 7.9 % -- the last two where the watermark caught up quickly during the span (watermark lag at the span's first reading p10/p50/p90 6.0/7.0/9.0 s). Tested on a commit-batched fixture at every phase between commits: the per-channel dose equals the trace file's `replayed_readings / channels`, and the re-delivered windows equal those the fixture's own operator clock says fired after the span's first reading, with the equality case exercised; both tests fail against the old rule, and the window test fails against `>=`. ADR-066's smoke result, 51 re-delivered readings, came from the old rule and was one commit's worth, not a measurement of the recorded crash (G-28). The ten derived pilot crash runs made under the old rule are moved to `runs/_discarded/pilot-attempt-2-derived/` and re-derived; the 25 pipeline runs they are computed from are unchanged. Limit: a span in event-time milliseconds assumes the run's sampling interval matches the trace's (1 s for both here); on another interval the same 3.0 s is a different number of readings -- faithful to "the same stretch of stream", no longer the recorded count.
**Amendment (architect, after re-deriving the pilot's crash runs):** anchored on each channel's own frontier, a channel that has stopped delivering keeps a frozen frontier, and every later crash re-delivered its last readings again although they were processed long before any recent checkpoint. In all five re-derived crash-alo runs, crashes 2 and 3 each had exactly one such channel -- `560_YAHOO_id_10`, a 1,421-point series among nine of 4,453 to 6,000 -- ended 570 to 580 s and 2,682 to 2,693 s of event time before the crash, while every other channel's frontier was within 1 s of the fleet's. That was 8 stale re-deliveries per run (120 rather than 112), and 4 of them were the only copies the live signals did not mark as in recovery (116 of 120). **A channel now joins a crash's span only if its delivered frontier is within R of the fleet's, f_c >= F - R**; the per-channel span is otherwise unchanged. Tested: a channel that ended before the crash re-delivers nothing, and an active channel lagging the fleet by 1 or 2 s still re-delivers exactly 4 at every phase between commits -- the second test fails against a single fleet-wide span [F - R, F], which is why the span stays per channel. Edge case, stated rather than handled: a channel that ends *inside* the span (F - R <= f_c < F) is active and re-delivers its last 4 readings by its own frontier, so up to three of them can be older than the fleet's replayed stretch. It did not occur in the pilot: no channel ended within 3 s before a crash.

## ADR-078 - Stage 2 runs on Explorer from a pushed archive, one ssh session per step; the pilot's foundation-model scores are CPU fp32
**Status:** accepted (architect, PIFA Phase 11 part 2)
**Context:** Stage 2 scores every exported run with each detector under each mitigation, too much CPU for the laptop, so it runs on Explorer as SLURM arrays -- ADR-074 numbered the tasks for that. Explorer has no checkout of this repository and there is no remote (G-13); Explorer may ask for authentication on every connection, and Windows OpenSSH cannot multiplex one; this machine has no rsync; and when the pilot was ready to score, the GPU nodes were fully allocated, the architect's other project's jobs among them.
**Decision:** (1) **Transport.** `experiments/pifa/sync_to_explorer.sh push|pull <config>`, **one ssh session per step**. `push` streams `git archive HEAD` -- what is committed and nothing else; a tree with uncommitted changes to tracked files is refused unless `--allow-dirty` -- with two files added to the archive, `COMMIT` (the SHA, since an archive has no .git) and `explorer.env` (`EXPLORER_CPU_PARTITION`), followed in the same stream by a tar of the matrix's runs, which the remote reads past the first archive's end with GNU tar `-i`. `~/vigil-pifa-code` is replaced, keeping one previous tree as `.prev`; each pushed run replaces its remote copy under `/scratch/$USER/vigil-pifa/runs/<matrix>/`; scores, other runs and `~/vigilrun` are never touched; a push is refused while `vigil-pifa` jobs are queued or running, since they read the tree it replaces. `pull` streams `scores/<matrix>/` and its SLURM logs back under `experiments/pifa/scores/`. Host, user and CPU partition come from `.env` (`EXPLORER_HOST`, `EXPLORER_USER`, `EXPLORER_CPU_PARTITION`), and a blank one stops the script. (2) **Provenance.** Every scored unit's marker records the commit that scored it -- `run_meta.code_commit()`, the shipped `COMMIT` file where it exists, git otherwise -- and the device, outside the resume hash. (3) **Resume.** A unit's resume hash includes a SHA-256 over the run's `stream.parquet` and `windows.parquet`, because a run's condition hash does not change when the run is redone or re-derived (G-29); this lands before any scoring. (4) **Jobs.** `slurm/setup_env.sbatch` builds `~/vigilbench` on the CPU partition exactly as `requirements-bench.txt` describes -- torch 2.5.1+cu121 first and held there by a constraint, momentfm `--no-deps` last, the package `--no-deps` -- then runs `check_bench_env.py`: every pin matches what is installed, and every sequence-level model loads through the scorer's own code and scores on the CPU, which also fills `HF_HOME`, so the scoring jobs run with `HF_HUB_OFFLINE=1`. `slurm/check_fp16.sbatch` is a separate job on `gpu-short` with a V100 and a 1 h limit (the partition allows 2 h), so setup never waits on the GPU queue: `check_fp16.py` scores 3 series x 400 windows of the matrix's first reference in fp16 on the GPU and fp32 on the CPU and fails unless the median relative difference is at most 0.5 %, the Spearman rank correlation at least 0.999 and no window is NaN in fp16 alone -- ten times looser than ADR-067's Ampere measurement. `slurm/submit_score.sh <config> [--gpu]` takes the task list from the new `run_matrix.py tasks`, which refuses while any Stage-1 run is missing, and submits one array per detector with explicit resources, wall time and log path: aggregate- and raw-level detectors on the CPU partition (2 CPUs, 8 GB, 1 h); sequence-level detectors on the CPU partition in fp32 (8 CPUs, 16 GB, 3 h) by default, or with `--gpu` on `gpu` on a V100 in fp16 (2 h), for the full matrix after a passing fp16 check. Every SLURM script starts with `module load anaconda3/2024.06` and the conda hook, submits with `sbatch` only and never names `~/vigilrun`; `*.sh` and `*.sbatch` are pinned to LF in `.gitattributes`, because `git archive` applies the checkout's line-ending conversion and bash stops at the first CR. (5) **Calibrate and analyze** run locally after `pull`. (6) **The pilot's foundation-model scores are CPU fp32.** All three pilot detectors run on the CPU partition, Chronos-Bolt-tiny at about an hour per task, because the GPU nodes were fully allocated. ADR-067's fp16-on-CUDA default does not apply to the pilot: its Chronos-Bolt-tiny numbers are fp32, which is also the precision the fp16 check takes as its reference, and every scored unit's marker says `cpu`.
**Alternatives:** rsync (not on this machine); a clone on Explorer (no remote exists, and a pushed .git would need `safe.directory` there as well); separate sessions for code and runs (rejected by the architect: a prompt per connection); GPU scoring for the pilot (no GPUs free, and moving some pilot tasks to fp16 later would put two numerics in one comparison); the fp16 check inside setup (rejected: setup would wait on the GPU queue); calibrate and analyze on Explorer as a dependent job (rejected: they are CPU-light, and results stay produced in one place); resuming on run_meta alone (rejected: a re-derived run keeps its condition hash; what the scores depend on is the inputs).
**Consequences:** Tested without Explorer (`tests/test_pifa_explorer.py`). Through a stand-in ssh that runs the remote half locally: push and pull each use exactly one connection; the pushed tree carries HEAD's SHA and the partition; a second push keeps the previous tree, replaces the runs and leaves scores alone; pull brings scores and logs back; a blank setting stops the script before any connection. Against stand-in `module`, `conda` and `sbatch`: the pilot is submitted as three CPU arrays (0-6, 7-13, 14-20) with explicit wall times and log paths, `--gpu` moves only the sequence detector to a V100, and nothing is submitted while a Stage-1 run is missing. Every SLURM file starts from the anaconda module, uses no `srun` or `salloc`, names `~/vigilrun` only in comments, has LF endings and parses. Run here: `check_bench_env.py` passed in `.venv-bench` (15 pins; all five sequence models loaded and scored offline), and `check_fp16.py` on the pilot's `reference-3e2101c01b-r0` on this laptop's RTX 3050 Ti compared 1,179 windows at a median relative difference of 0.025 % and a rank correlation of 0.999998 with no fp16-only NaN -- consistent with ADR-067, and still not a V100 measurement. **Nothing has been pushed to or run on Explorer.** Costs: every push re-sends all of a matrix's runs (128 MB for the pilot), since without rsync nothing sends differences; the push guard relies on job names beginning `vigil-pifa`; and with `HF_HUB_OFFLINE=1` a model missing from `HF_HOME` fails its task instead of downloading.

## ADR-079 - CAAS v2: cadence-based completeness for the wait (A) and the late penalty only while incomplete (C)

**Status:** Accepted (amended 2026-11-08)
**Date:** 2026-11-03 (Proposed); accepted 2026-11-08
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer; accepted by the architect with the amendments below, before any code.
**Scope:** window-level CAAS only.
- **What changes:**
  - (A) the completeness that CAAS's wait and its component 3 update gate read;
  - (C) the late term of component 2.
- **What does not change:**
  - Point (RAW) detectors take the point path (ADR-081, ADR-082), so zscore-point results do not change. ADR-081's P2 is the point-level analogue of A, and it is off.
  - The detectors and the Flink pipeline.
- **Why now:** built under ADR-083's option A, before the freeze.

> Nothing under "Decision" is built yet. "Context" was measured on 2026-11-03 (smoke run) and 2026-11-04 (B-check).

### Context (built and measured)

**Smoke run** `smoke-stall-r0` (commit `6a20735`, Tuning split, 2 TSB-AD-U series, 5 stalls of 60 s, 30 s windows sliding every 10 s):

- 5 of 565 interior windows were short (21-27 of 30 readings). The live signal reported completeness 1.0 for all 5.
- Windows lying fully inside a stall never fired. Example, stall-0001: 4 consecutive windows missing.
- 26 of the 60 readings held in stall-0001 were dropped as late.
- **Cause:** `expected_in_span` (signals.py:164-183) counts a reading as missing only when a later sequence number has arrived. During a stall nothing arrives, so nothing counts as missing.
- **The late penalty after the stall:** when the backlog is released, `u_late` is nonzero on 465 of 1022 stall versions and sits at its 0.5 cap on 330 of them (11 first firings, 319 revisions). So tau_eff = 1.5 x tau on exactly the windows where the delayed data, and any anomaly in it, first appears. All 465 overlap a stall episode.
- The CAAS horizon defaults to 30 s (caas/config.py:21); the smoke stall held readings for 60 s.
- **By contrast,** `smoke-late-r0` flagged 166 of 166 short windows correctly. Late data is handled; stalls are not.

**B-check** (`77eefe7`, the pilot's ten u10 series, stall10, zscore): the same blind spot at scale. 355 windows never fired against the reference, and all 80 short windows reported completeness 1.0.

**ADR-081's dev evaluation** (`07dce47`): its P2 raised the point threshold from a cadence-based trailing completeness, and that cost a true anomaly after stalls. On `300_TODS`, tau 1.467 was raised to 1.666 and the anomaly was missed although `none` detected it. A completeness that *raises tau* after stalls is a measured failure mode in this project.

Evidence: `docs/PIFA_PREP_NOTES.md` (DRAFT), Task 3 section; `docs/PROGRESS.md` section 0 (B-check, ADR-081 dev evaluation).

### Decision

Two changes to window-level CAAS, each behind its own switch. **Both default to off**, so every existing result reproduces unchanged. A later commit turns both on only if v2 enters the freeze (validation below), as ADR-082 changed a point-level default.

#### (A) Cadence-based completeness for the wait and the update gate: `expected_from_cadence` (default false)
- **Cadence estimate:** per channel, the reading interval is estimated causally from the last K = 120 delivered distinct readings (median event-time spacing).
  - It uses delivered records only, never fault logs or labels.
  - It applies only after K readings have been seen, and only while the spacing's coefficient of variation is <= `cadence_max_cv` = 0.1. Otherwise A falls back to the reconciled count.
- **Cadence completeness** = observed / max(reconciled expected, round(window_ms / cadence)).
- **It drives only two things:**
  - the wait: `is_complete`, which decides provisional, confirm and retract;
  - component 3's update gate, so a stall-shortened window does not update the detector's state.
- **It never enters the adaptive threshold.** `w_missing` keeps reading v1's reconciled completeness, so A never raises tau.
  - **Why:** ADR-081's P2 raised the threshold from a cadence-based completeness and cost a true anomaly after stalls (Context).
  - **Why it would bite here:** under `drop` with 60 s stalls, longer than the 30 s horizon, a stall-shortened window may never become complete, because its held readings are dropped as late. `_decide_window` lets a window that never completes alert only if it cleared tau_eff while incomplete. A threshold raised there would turn a v1 detection into a v2 miss.
  - So A makes CAAS wait; it does not make CAAS harder to convince.
- **Both completeness values travel on every scored row:** v1's reconciled one, and the cadence one when A is on. Decision code reads whichever the switch says.
  - Through the update gate, A changes what is scored, so it joins the scoring settings when protection is on.
  - With protection off, the gate ignores completeness, so one scoring directory serves A on and A off.
  - **Window CAAS scoring directories per detector: 3** ({S on, A on}, {S on, A off}, {S off}).
- **Effect:** a window cut short by a stall reads as incomplete when it fires (for example 24/30 -> 0.8). Component 1 raises a provisional alert and waits, and component 3 keeps the short window out of the detector's state.

#### (C) Late penalty only while incomplete: `late_penalty_only_incomplete` (default false)
- When true, the `u_late` term applies only to versions that are not complete (`is_complete` false; A's notion of complete when A is on).
- A version that is complete is judged against the base tau, however late its readings arrived.
- **Effect:** once the backlog fills a window, an anomaly in it is judged at the normal bar. Detection is delayed by the stall, not suppressed by it.

A and C work as a pair: A tells CAAS to wait; C judges fairly once the wait ends.

#### Labels
The v2 switches add their own letters to `CAASConfig.label`: **K** for A (cadence) and **L** for C (late penalty only while incomplete).
- v1's default keeps `caas-PAS`, and all on is `caas-PASKL`, so v1 and v2 never share a label.
- `point_label` is unchanged.

#### Two ablations
- **On Tuning:** the 2 x 2 {A off, on} x {C off, on}, with P, A (adaptive) and S on. It is the validation below.
- **On Eva:** ADR-083's one-off design. All on, each single component off (P, A, S, v2-A, v2-C), and all off; C = 6.

### Options Considered

#### Option 1: A + C, separate switches, A for the wait and update gate only (chosen)
| Dimension | Assessment |
|---|---|
| Complexity | Low-Med: one signal and one threshold change in existing modules, plus a second completeness value on scored rows |
| Cost | A changes the C3 update gate, so CAAS needs a third scoring directory per window detector |
| Risk | Low: defaults off preserve current behaviour; A cannot raise tau |
| Evaluability | High: a 2 x 2 on Tuning, and ADR-083's one-off ablation on Eva |

**Pros:** fixes both observed problems; small; ablatable; avoids the failure P2 showed.
**Cons:** A assumes a regular reporting rhythm. It does not reveal windows that never fire. A window that never completes is still judged at v1's tau_eff.

#### Option 2: (B) Missing-window signal
Flag a slide-grid window that should have fired by the watermark but did not.

**Pros:** the only option that makes never-fired windows visible.
**Cons:** a new signal type, larger and riskier. **Deferred,** and outside ADR-083's freeze.

#### Option 3: Lower `w_late` globally
**Pros:** a one-line change.
**Cons:** it also weakens the penalty while windows are genuinely incomplete, when the penalty is justified. **Rejected.**

#### Option 4: Change nothing, report only
**Pros:** no new code.
**Cons:** leaves a known suppression of anomalies on released data. **Rejected as the end state**; kept as the "before" baseline (v1) in both ablations.

#### Option 5: A also feeds the adaptive threshold (the Proposed text's A)
**Rejected (architect, 2026-11-08):** it is the mechanism by which P2 cost a true anomaly (Context), and it would bite hardest exactly where windows never complete.

### Trade-off Analysis
- **Option 1** addresses both measured failures (a false "complete" before a stall, over-penalised windows after it) with the least new machinery, and every effect can be separated in the ablation.
- **Option 2** covers the remaining gap but costs more.
- **The Task 2 coefficient corrections** (the duplicate term about 2x the derived inflation; the missing term without null inflation) are **deferred** (ADR-083). v1's coefficients are kept, and the mismatch is reported as a limitation.

### Consequences
- **Easier:** stalls become visible at fire time for windows that fire short; such windows stop updating the detector's state; anomalies in released data are judged at the normal threshold.
- **Harder:** two new parameters, K = 120 and `cadence_max_cv` = 0.1. They were fixed by the architect before any code and are used unchanged in the validation.
- **Limitation (stated, not tested):** TSB-AD replay is perfectly regular (event time = index x interval), so A will look better here than on irregular real sensors. The jittered-cadence check is dropped from the validation and reported as a limitation.
- **Edges:** A can mark series-start and series-end windows incomplete. The warm-up of K readings and the existing expire logic must cover them. Criterion (1) checks the clean reference, and edges are reported separately.
- **Horizon:** C helps only if the backlog arrives within the CAAS horizon. Under the matrix's 60 s stalls with the 30 s horizon, windows whose held readings are dropped never complete. A makes them wait; C cannot help them; they are decided at v1's tau_eff. The stall-duration sweep measures how much of this there is.
- **Still invisible without B:** windows that never fire.

### Validation plan (fixed 2026-11-08, before any code)

**Runs.**
- **Series:** the 24 TSB-AD-U Tuning series that pass the pilot's selection rule.
- **Conditions:** floor `clean-eo`; `stall5` and `stall10` (60 s stalls); `late10`; `dup5`.
- **Pipeline:** exactly-once, `drop`, 20x, R = 1.
- **Stall-duration sweep at 10 %:** stalls of 15, 30, 60 and 120 s. The 60 s point is `stall10` itself.
- **Detectors:** the window detectors, zscore and chronos-bolt-tiny.
- **CAAS settings:** the 2 x 2 {A} x {C} with P, A (adaptive) and S on. v1 is A and C off; v2 is A and C on.
- **Data:** Tuning only, no Eva data.

**Criterion** (pre-registered by the architect, verbatim):
> On the Tuning validation runs, v2 (A+C on) "enters the freeze" if ALL of:
> (1) clean reference: 0 additional interior windows flagged incomplete (series edges reported separately);
> (2) stall runs: >= 80% of short interior windows flagged incomplete at fire time (ground truth from faults.parquet, evaluation only; v1 = 0%);
> (3) v2 adds 0 pipeline-missed anomalies vs v1, summed over all validation runs;
> (4) E(v2) <= E(v1) on every condition, AND E(v2) < E(v1) summed over the stall runs (if E(v1) = 0 there: "no effect to remove", not judged; then (1)-(3) decide).
> False alarms in every 2x2 cell reported, not judged. Otherwise v2 is reported as a negative result, switches kept, freeze goes ahead with v1.

**How it is applied.**
- **E** = pipeline-induced false alarms + pipeline-induced missed anomalies (METRICS.md section 4), summed over the 24 series.
- **`faults.parquet`** is read only by the evaluation, never by CAAS (ADR-081's leakage rule).
- **Three readings, proposed by the implementer and CONFIRMED by the architect on 2026-11-08, before any validation run:**
  - "the validation runs" are the four conditions plus the sweep's 15, 30 and 120 s runs;
  - "the stall runs" are `stall5`, `stall10` and those three sweep runs;
  - the criterion is applied to each window detector separately, and v2 enters the freeze only if all four parts hold for both zscore and chronos-bolt-tiny.
- If a part fails, it is reported. The criterion is not changed after any result.

**Amendment (architect, 2026-11-08, before any code).** Changes from the Proposed text (`ef3aeaf`):
- A drives only the wait and the update gate, and `w_missing` keeps v1's completeness. Option 5 records the rejected alternative.
- The criterion was replaced by the pre-registered one above. The old criteria 2 and 4 were not pass/fail, and criterion 3 looked only inside stalled spans.
- K = 120 and `cadence_max_cv` = 0.1 were fixed. Switch C was renamed from `late_penalty_when_complete` (default true) to `late_penalty_only_incomplete` (default false). Both v2 switches default to off, and v2 has its own label letters.
- The scope is windows only; the two ablations and three scoring directories are stated.
- The validation runs were fixed, and the jitter check dropped to a limitation.
- The status, the deciders and the action items were updated: the pilot was NO-GO (`a387c78`), the decision to continue is ADR-080's, and v2 is built because ADR-083 chose option A.
- Context: the B-check and ADR-081's dev evaluation were added, and the `config.py` line was corrected.

### Action Items
1. [x] Commit this ADR as Proposed (`ef3aeaf`).
2. [x] Accepted (amended 2026-11-08) under ADR-083's option A, before any code. This replaces "pilot go/no-go": the pilot was NO-GO, and ADR-080 decided to continue.
3. [x] Implement A and C behind switches, both off by default (`cacb564`), with:
   - both completeness values on scored rows;
   - A in the scoring settings when protection is on;
   - the K and L label letters;
   - unit tests, each failing on today's code where it changes behaviour;
   - the full suite.
4. [x] Validation: **NEGATIVE RESULT** (`5d7ca2c`; config `45525bc`, evaluation `b51b49e`). Parts (1)-(3) passed for both window detectors; part (4) failed for both. Checklist:
   - the config committed before any run;
   - Stage 1 on Tuning, then scoring and calibration;
   - the criterion applied mechanically;
   - the result in `docs/PROGRESS.md`.
5. [x] Task 2 coefficient corrections: **deferred** by ADR-083. v1's coefficients are kept, and the mismatch is reported as a limitation.
6. [ ] Revisit Option 2 (B) after item 4. It is outside ADR-083's freeze.
7. [ ] Only if v2 enters the freeze: one commit that turns both v2 switches on by default, before the freeze. **Not done:** v2 did not enter the freeze (item 4). **Superseded by ADR-084:** A alone passed its fresh test, and `df84516` turned only `expected_from_cadence` on by default; C stays off.

## ADR-081 - Point-level CAAS: provisional-then-settle, trailing cadence completeness, event-order protection

**Status:** Accepted (amended 2026-11-05, before any code)
**Date:** 2026-11-05
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer; accepted by the architect with one amendment to criterion (2), below, before any code was written.
**Scope:** CAAS for RAW (point-level) detectors, and one new baseline mitigation, `point-reorder`. Window-level CAAS, the detectors and the Flink pipeline are unchanged.
**Number:** ADR-080 is reserved by `docs/PROGRESS.md` section 5 (b), "why we continue after NO-GO", so this is ADR-081.

> Nothing under "Decision" is built yet. Everything under "Context" was measured on 2026-11-04 and 2026-11-05.

### Context (built and measured)

B-check: config `77eefe7`, runs `experiments/pifa/runs/bcheck/`, scores `experiments/pifa/scores/bcheck/`. Tuning split, the pilot's ten u10 series, at-least-once, `drop`, 20x, one repeat (`docs/PROGRESS.md` section 0).

- Verdict **BUILD** under the rule fixed before the runs: late10 E_point 16 vs E_win 3; stall10 E_point 4 vs E_win 4.
- All 20 point-level pipeline errors are false alarms. 0 pipeline-missed anomalies for either detector under either fault.
- **late10 is an order effect.** The 16 incidents (24 alerting readings) are on-time readings scored out of event order, each within 0.05 of tau; 13 of the 16 are on `300_TODS` (tau 1.467; 271 of its 4,880 reference scores lie within 0.05 of tau). Rescoring the run's forwarded readings in event-time order with the same `PointZScore` removes all 16, and its scores then equal the reference's to within 0.01.
- **stall10 is a gap effect.** The 4 incidents (33 alerting readings) are on-time readings, none of them held by a stall. Within-channel arrival order is already event order there, so sorting changes nothing. The detector's state lacks the dropped readings -- the nearest 87 to 303 s before the alert -- and its scores sit up to 0.25 above the reference's. **0 of the 33 carried any live reading-level signal** (`duplicate_suspect`, `sequence_gap_before`, `behind_watermark`, `recovery_in_progress`); in late10, 6 of 24 had `sequence_gap_before > 0` and none any other.
- **Duplicates.** Pilot `u10-dup5-eo`, zscore-point, `none`: 18 pipeline false alarms and 0 misses in each of the 5 repeats; under `dedup-perfect`, 0.
- The pilot's point rows under window-level CAAS reached no decision; since `117a401`, `decide()` refuses them and the analysis reports the cell as n/a.
- Checked for this design on live fields only, no CAAS outcome computed, on the reference, late10, stall10 and pilot `u10-dup5-eo-r0` respectively: forwarded readings that arrived when the series' delivered watermark already stood at or past their event time + 30 s, **0 of 52,874 / 52,640 / 50,703 / 55,518**; within-channel event-time inversions among forwarded readings 0 / 5,052 / 0 / 2,515; `duplicate_suspect` readings 0 / 0 / 0 / 2,644.
- DERIVED: the point z-score's decayed reference (decay 0.995) has an effective memory of 1 / (1 - 0.995) = 200 updates (`docs/PIFA_PREP_NOTES.md` section 1).

### Decision

When the detector is RAW, `caas` runs a **point path** instead of the window path: three components, each behind its own switch in `CAASConfig`, all defaulting to on. Window-level CAAS keeps its behaviour, its scoring parameters, its output directories and its decisions exactly; the new settings enter only the point path.

**Inputs (leakage rule).** The point path reads only live fields of `stream.parquet`: event time, seq, value, arrival index, watermark, disposition and the reading-level signals. It never opens `labels.parquet` or `faults.parquet`. It scores the readings a RAW detector sees today, the forwarded dispositions (`in`, `partial`, `refire`, `revised`), and takes its clock from every delivered row's watermark.

**Clock and settling.** Per series, the settle frontier is the running maximum of the delivered `watermark_ms` in arrival order -- the reader-side windows' clock (ADR-069). A reading at event time t **settles** at the first arrival at which the frontier reaches t + `horizon_ms` (CAAS's existing default, 30 s), so readings settle in event-time order. Scoring emits two kinds of version per forwarded reading: `arrive`, at its arrival, and `settle`, at its settle moment (the arrival index of the row that moved the frontier past it). A reading whose slot has not settled when the stream ends has no `settle` version. A reading whose slot has already settled when it arrives is scored, decided and folded at its arrival; under `drop` with the default horizon a forwarded reading cannot arrive that late (DERIVED: it is in at least one open window, so the watermark is below t + 30 s), and on the four dev runs none did (Context).

**Settled state.** One detector state per series, folded at settle moments, in event-time order, over the readings settled so far. A `settle` version is scored against this state immediately before its own reading is folded. Copies with the same event time are ordered by arrival; a copy's versions join its original's unit, keyed (channel, event time) as baseline alerting keys points, and the unit is decided at its first `settle` version.

**P1 `point_provisional` -- provisional, then settle.** The decision over one unit's versions in arrival order is window-level component 1's rule, with `settle` in the role of the version that completes the window:
- an `arrive` version that clears its threshold raises `provisional`;
- the first `settle` version decides: `confirm` if it clears its threshold, `retract` if not; if no provisional was raised and it clears, `alert`, raised and confirmed at the settle frontier;
- a provisional whose reading never settles stays provisional and is counted as unsettled (`experiments/pifa/METRICS.md` section 2).

With P1 off, each unit is decided once, at its first `arrive` version, and `settle` versions are ignored. DERIVED: with P1 on, the confirmed set is exactly the set of units whose first `settle` score clears its threshold; arrival scores change only what is raised early.

**P2 `point_trailing` -- trailing cadence completeness and the adaptive threshold.**
- Cadence: per channel, c is the median spacing between consecutive distinct event times among the first `point_cadence_warmup` (default 120) distinct forwarded event times delivered, sorted. Learned from delivered event times only. Until it is learned, u_point = 0.
- For a version of a reading at t decided at moment m: expected E = min(W, floor((t - t_first) / c)) slots in the trailing span [t - W * c, t), with t_first the channel's earliest forwarded event time delivered by m; present P = distinct forwarded event times in that span delivered by m; trailing completeness = 1 if E = 0, else min(1, P / E).
- u_point = w_missing * (1 - trailing completeness); tau_eff = tau * (1 + kappa * u_point), with CAAS's existing `w_missing` (1.0) and `kappa` (1.0). With P2 off, tau_eff = tau.
- W = `point_trailing_n`, default **200**: the point z-score's effective memory (Context), because a missing reading biases the reference for as long as the reference remembers it.
- Every version is judged against its own tau_eff, as window-level component 2 does. On a complete span u_point = 0, so the clean operating point is the calibrated one. E, P and the trailing completeness are computed during scoring and stored on each version.

**P3 `point_protect` -- event-order protection.** With P3 on, a reading whose live `duplicate_suspect` is set (its channel, seq and event time were delivered before) never folds, and `arrive` versions are scored against the settled state: nothing folds out of event order, and nothing folds before it settles. With P3 off, `arrive` versions are scored against a second, live state folded at arrival, in arrival order, every copy included -- exactly as under `none` -- and the settled state folds every copy too.

**Ablation identity.** With P1, P2 and P3 all off, the point path's scores and alerts are exactly `none`'s; a test pins it. Only P3, `horizon_ms`, `point_trailing_n` and `point_cadence_warmup` change what is scored; P1 and P2 are decision settings over the same scored versions, so settings differing only there share one scoring run, as in ADR-070.

**Baseline `point-reorder` (new mitigation).** RAW detectors only; a window-level detector raises. Readings are held until their slot settles, by the same clock and horizon, then scored and folded in event-time order, every copy included, and each is decided once, at settle, against tau. No provisional alerts, no adaptive threshold, no de-duplication. Its scores equal the point path's `settle` versions with P3 off (DERIVED; a test pins it), so it isolates what reordering alone buys.

**Output and analysis.** Point-CAAS rows carry kind `arrive` or `settle`, the trailing-completeness fields and the usual decision frontier. The analysis decides them with a point-level decision process, not `decide()`, under its own label; `decide()` keeps refusing point rows; the `n/a: point-level CAAS not implemented` status is removed for RAW x caas cells. Threshold-free metrics take each unit's last decided version (`settle` with P1 on, `arrive` with it off), with the adaptive scale divided out as METRICS.md section 8 says.

### Options Considered

#### Option 1: P1 + P2 + P3, separate switches, plus `point-reorder` (chosen)
| Dimension | Assessment |
|---|---|
| Complexity | Medium: a second scoring path for RAW detectors and one decision process |
| Cost | Point z-score scoring is cheap: 1.6 s per 10-series run on CPU, measured in the B-check |
| Risk | Low for existing results: no window-level code path or parameter changes |
| Evaluability | High: a 2^3 ablation, and `point-reorder` separates reordering from the rest |

#### Option 2: reordering alone as the method
**Pros:** removes the late10 mechanism by construction. **Cons:** blind to gaps -- under stall10 sorting changes nothing -- and to duplicates. Kept as the baseline the method must not lose to.

#### Option 3: suppress alerts on readings that carry a live signal
**Cons:** 0 of 33 stall10 alerting readings and 6 of 24 late10 ones carried a signal, so it could act on at most 6 of the 57. **Rejected.** (The existing `gate` already does this for points.)

#### Option 4: fold dropped readings from the reader's side output
The reader-side window baselines and window-level CAAS build windows from every delivered row, dropped ones included (ADR-069); doing the same here would remove the stall10 gap at its source.
**Cons:** the point detector would no longer see what the pipeline forwarded, which is what `none` and every RAW baseline measure, and it would hide the gap P2 exists to price. **Not chosen by the implementer; open for the architect** (next section).

### Choices made here that the architect has not ruled on
1. Forwarded readings only; Option 4 not taken.
2. A provisional is raised against the version's own tau_eff, not the base tau -- the window-level rule. It changes what is raised early, not what is confirmed.
3. A unit not provisional at arrival but clearing at settle raises `alert` at settle -- the window-level rule for a version that completes an open window. Without it, a reading that clears only under event order could never alert.
4. A reading arriving after its slot settled is decided and folded at arrival, not re-inserted with a rebuilt state. It did not occur on the dev runs.
5. Defaults, fixed here and not tuned: W 200, cadence warm-up 120, horizon 30 s, kappa 1, w_missing 1.

### Pre-registered dev criterion (verbatim, fixed before any result exists; (2) amended by the architect before any code)

> On Tuning runs bcheck late10 + stall10 and pilot u10-dup5-eo-r0, detector zscore-point,
> point-level CAAS "earns its place" if ALL of:
>  (1) pipeline errors(caas) < pipeline errors(none) on late10 AND on stall10;
>  (2) pipeline errors(caas) < pipeline errors(point-reorder) on stall10;
>  (3) caas adds 0 pipeline-missed anomalies vs none, summed over all three runs.
> Median confirmation delay vs none and vs point-reorder is reported as a cost, not a criterion.

**Amendment (architect, 2026-11-05, before any code or result).** Criterion (2) as first written read "pipeline errors(caas) <= pipeline errors(point-reorder) on at least one of them". On late10, caas and `point-reorder` confirm on the same scores, so (2) as written is met by construction; stall10 is the only case where P2 is tested and reordering alone cannot help. (2) is therefore strict and on stall10 only.

Applied with every default, each run against its clean reference scored the same way (`reference-3e2101c01b-r0`, shared by all three runs), with that reference's calibration (identical to the pilot's). Pipeline errors as in METRICS.md section 4.

**What it can and cannot show, stated before the result.** The design was written after the B-check facts were known and the criterion is evaluated on the same runs, so it can show that the mechanism does what it was built to do there, not that it generalises -- that is the Eva evaluation's job (ADR-071). Two parts are close to determined by construction (DERIVED, not measured): P1 confirms on `settle` scores, which on these runs are the event-time-order rescoring that removed all 16 late10 false alarms, so (1) on late10 largely checks the implementation against that counterfactual; and on late10 caas and `point-reorder` confirm on the same scores, differing only through P2 and P3 -- which is why the amended (2) does not look at late10. stall10 is where the outcome is not settled in advance: sorting changes nothing there, so it rests on P2.

### Consequences
- **Easier:** point detectors get CAAS's provisional/confirm/retract and adaptive threshold, and the pilot's n/a cells get a method.
- **Harder:** every confirmed point alert waits for its slot to settle, about `horizon_ms` plus the watermark lag -- roughly 38 s at the defaults (30 s + the 8.0 s lag at 20x, ADR-058; DERIVED) -- reported as a cost against `none` and `point-reorder`. Readings in a series' last horizon cannot confirm.
- **Threat to validity:** P2 raises tau after a gap for as long as W expected readings, so a real anomaly just after a stall is judged at a higher bar; criterion (3) watches for it. TSB-AD replay has a perfectly regular cadence, so the cadence estimate is easier here than on real sensors (as for ADR-079 A).
- **Unchanged:** window-level CAAS -- code paths, parameters, output directories and the pilot's analysis.

### Validation plan (fixed before any code is written)
- Unit tests per component, each shown to fail against the pre-change code: provisional confirm and retract on an out-of-order arrival; trailing completeness dropping after a stall and raising tau_eff; a duplicate never folding; `point-reorder` equal to event-order scoring; all-off equal to `none`; a leakage test that the point path never opens `labels.parquet` or `faults.parquet`. Full suite.
- Dev evaluation: zscore-point under `none`, `point-reorder` and `caas` on the three bcheck runs (into `scores/bcheck/`) and on the pilot's `reference-3e2101c01b-r0` and `u10-dup5-eo-r0` (into a new `scores/bcheck-dup/`, never `scores/pilot/`). Reported per run and mitigation: pipeline false alarms, pipeline missed, recovered, median confirmation delay, provisionals raised / confirmed / retracted. The criterion applied mechanically: EARNS or DOES-NOT-EARN. Defaults only; nothing changed after a result is seen.

### Action Items
1. [x] Commit this ADR as Proposed (`ab784a1`).
2. [x] Architect review: Accepted with criterion (2) amended, before any code.
3. [x] Implement P1 to P3 and `point-reorder` with the tests above (`c780a8a`); suite without the integration tests 962 passed (Docker was not running, so those were not run).
4. [x] Dev evaluation: **DOES-NOT-EARN** (`07dce47`); criterion (3) failed. Follow-up: ADR-082.

## ADR-082 - Point-level CAAS default is P1 + P3; P2 off after its dev failure

**Status:** Accepted (amended 2026-11-07, before any run)
**Date:** 2026-11-07
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer at the architect's direction; accepted by the architect with one amendment to the criterion, below, before any code or run.
**Scope:** the default of one switch in `CAASConfig` (`point_trailing`), and a fresh pre-registered test of point-level CAAS. Amends ADR-081's defaults; everything else in ADR-081 stands. Window-level CAAS is unchanged.
**Number:** ADR-080 stays reserved (`docs/PROGRESS.md` section 5 (b)), so this is ADR-082.

> Nothing under "Decision" is built yet. "Context" was measured; the exploratory table is labelled as such and is not evidence for the decision's test.

### Context (built and measured)

ADR-081's dev evaluation (`07dce47`; zscore-point, defaults, Tuning, pipeline errors summed over the pilot's ten u10 series) was **DOES-NOT-EARN**: criteria (1) and (2) met, (3) failed.

- **P2 caused the failure.** On stall10 caas added one pipeline-missed anomaly that `none` and `point-reorder` both detect: `300_TODS`, labelled 2,555 to 2,754 s. Its points at 2,681-2,690 s settled at 1.62-1.65, above tau 1.467 and below tau_eff 1.666, the threshold P2 raised after two stalls (trailing completeness 0.865).
- **Without P2's harm, P1 and P3 did what they were built for.** Pipeline errors, none / point-reorder / caas (all three components): late10 16 / 0 / 0; dup5-eo 18 / 14 / 0; stall10 4 / 4 / 3 (2 false alarms, 1 miss).
- **Cost** under caas and `point-reorder`: a confirmed point alert waits a median 38.0 s past its own event time (0 under `none`).

### Exploratory, not evidence: P1 + P3 on the same dev runs

P2 is a decision setting (ADR-081), so P1 + P3 is read from the caas versions already scored for ADR-081 with `point_trailing=False`; nothing was re-scored. These are the runs the design was made on, and this table was computed **after** the dev result was known, so it says what P1 + P3 does there and nothing more.

| run | mitigation | FA | M | E | recovered | lag (s) | P / C / R / S / U |
|---|---|---|---|---|---|---|---|
| late10 | none | 16 | 0 | 16 | 0 | 0.0 | - |
| late10 | point-reorder | 0 | 0 | 0 | 0 | 38.0 | - |
| late10 | caas P1 + P3 | 0 | 0 | 0 | 0 | 38.0 | 2088 / 413 / 1671 / 24 / 4 |
| stall10 | none | 4 | 0 | 4 | 0 | 0.0 | - |
| stall10 | point-reorder | 4 | 0 | 4 | 0 | 38.0 | - |
| stall10 | caas P1 + P3 | 4 | 0 | 4 | 0 | 38.0 | 1789 / 490 / 1287 / 22 / 12 |
| dup5-eo | none | 18 | 0 | 18 | 0 | 0.0 | - |
| dup5-eo | point-reorder | 14 | 0 | 14 | 0 | 38.0 | - |
| dup5-eo | caas P1 + P3 | 0 | 0 | 0 | 0 | 38.0 | 2098 / 414 / 1680 / 26 / 4 |

Columns as in `docs/PROGRESS.md` section 0: FA / M pipeline false alarms / missed, E their sum, lag the median confirmation frontier minus the point's event time, P / C / R / S / U provisionals raised / confirmed / retracted, alerts raised at settle, unsettled units. P1 + P3 adds no missed anomaly on any of the three runs, and leaves stall10 exactly where `none` and `point-reorder` leave it.

### Decision

- `CAASConfig.point_trailing` defaults to **False**. `point_provisional` (P1) and `point_protect` (P3) stay on. The point-level default label becomes `caas-pt-PS`.
- **P2 stays as a switch**, for the ablation, and is reported as a **negative result**: on the dev runs it cost a true anomaly after stalls, and its one gain -- stall10's false alarms 4 to 2 -- came with that miss, for a net of 4 to 3 errors.
- **Stall gaps for point detectors are OPEN.** This ADR does not fix them: P1 + P3 is not expected to change stall10, where sorting changes nothing and the drift comes from readings the pipeline dropped. A "hold, don't raise" variant of P2 -- delay the decision while trailing completeness is low instead of raising tau -- is **future work, not built here**.
- Nothing else in ADR-081 changes: P1, P3, the settling clock, `point-reorder`, the leakage rule, the defaults W 200 and cadence warm-up 120 (now used only when P2 is switched on).
- The scoring directory does not change: P2 is a decision setting, so `caas-pt-PS` and `caas-pt-PTS` share one scoring run.

### Pre-registered criterion (verbatim, fixed before any new run exists; amended by the architect before any run)

> On FRESH Tuning series (the TSB-AD-U Tuning series that pass the pilot's selection rule and are NOT in the pilot's u10 list), zscore-point, conditions late10, stall10, dup5 (at-least-once, drop, 20x, 1 repeat), CAAS with P1+P3 "earns its place" if ALL of:
>  (1) E(caas) < E(none) on late10 AND on dup5;
>  (2) E(caas) < E(point-reorder) on dup5;
>  (3) caas adds 0 pipeline-missed anomalies vs none, summed over all three conditions.
> stall10 is reported, not judged (P1+P3 is not expected to change it).
> If E(none) = 0 on late10 or dup5, that part of (1) and (2) is reported as 'no effect to remove' and not judged; the verdict rests on the remaining parts. If both late10 and dup5 have E(none) = 0, the verdict is INCONCLUSIVE (no effect to remove).

**Amendment (architect, 2026-11-07, before any run).** The last two sentences of the criterion were added: a condition with no pipeline-induced errors under `none` cannot show a reduction, and should not count as a failure of the method. Criterion (3) is unaffected and always judged.

**The fresh series, pinned now** (computed from the benchmark's Tuning list and the rule in `configs/pilot.yaml`: first labelled anomaly at or after the training span and before the 6,000-point cut; 24 Tuning series pass, 10 are the pilot's, these 14 remain; all univariate):
`004_NAB_id_4_Facility_tr_1007_1st_1437`, `007_NAB_id_7_Traffic_tr_624_1st_2087`, `012_NAB_id_12_Synthetic_tr_1007_1st_2787`, `021_NAB_id_21_WebService_tr_500_1st_565`, `045_WSD_id_17_WebService_tr_2566_1st_2666`, `070_WSD_id_42_WebService_tr_2102_1st_2202`, `146_MSL_id_7_Sensor_tr_554_1st_1172`, `347_UCR_id_45_Sensor_tr_2851_1st_5365`, `386_UCR_id_84_Environment_tr_2046_1st_5703`, `543_SMAP_id_13_Sensor_tr_2020_1st_4550`, `573_YAHOO_id_23_Synthetic_tr_500_1st_623`, `583_YAHOO_id_33_WebService_tr_500_1st_1616`, `643_YAHOO_id_93_WebService_tr_500_1st_1038`, `864_OPPORTUNITY_id_23_HumanActivity_tr_895_1st_995`.

**How it is applied.** Conditions as the bcheck and pilot defined them: late10 = 10 % late, exponential delay scale 9,000 ms, min 6,000 ms; stall10 = source stalls of 60 s over 10 % of the sources' span; dup5 = 5 % re-sent, gap uniform 0 to 20 s. 6,000 points, 1 s interval, seed 20261011. Each run against its own clean reference (exactly-once, no faults, same late policy and speed), scored the same way, thresholds calibrated on that reference (q 0.99, as `calibrate.py`). E = pipeline false alarms + pipeline missed (METRICS.md section 4), summed over the 14 series. (3) counts, per labelled anomaly, those pipeline-missed under caas and not under `none`. Defaults only; nothing tuned after a result.

**What it can and cannot show.** These series played no part in designing P1 or P3 or in choosing this default. One caveat stated now: `004_NAB_id_4` was in the late and stall smoke runs (`f26779b`), which were plumbing checks with no labelled outcome computed. One repeat, 14 series, Tuning only: a pass says P1 + P3 holds on series it was not built on, not that it generalises to Eva (ADR-071).

### Options Considered

#### Option 1: P1 + P3 as the default, P2 off but kept (chosen)
**Pros:** removes the dev runs' late and duplicate errors without the miss P2 caused; P2's result stays reproducible in the ablation. **Cons:** stall gaps stay unaddressed for point detectors.

#### Option 2: keep P2 on and re-tune W or kappa
**Rejected:** tuning a parameter after seeing its dev failure, on the same runs (ADR-071's rule).

#### Option 3: remove P2
**Rejected:** a negative result is reported, and the ablation needs the switch to show it.

#### Option 4: "hold, don't raise" P2
**Deferred:** a new mechanism with its own design and test; not built here.

### Consequences
- **Easier:** the point-level default is the part of ADR-081 that did not cost a detection on the dev runs.
- **Harder:** point detectors keep the stall-gap false alarms (stall10 4 errors on the dev runs, unchanged).
- **Cost:** the 38 s confirmation wait is unchanged.
- **Analysis:** the pilot's old point-level CAAS score directories, scored before ADR-081, now raise in the analysis (`c780a8a`); they must be re-scored or excluded before the pilot's analysis is re-run.

### Validation plan
- Code: `point_trailing` default False; tests updated to name P2 where they test it; full suite with the Docker stack up, integration tests included.
- `experiments/pifa/configs/bcheck2.yaml`: the 14 fresh series, conditions late10, stall10 and dup5 under at-least-once, `drop`, 20x, 1 repeat; committed before any run. Stage 1 into `runs/bcheck2/`; zscore-point under `none`, `point-reorder` and `caas` into `scores/bcheck2/`; calibrated on its own clean reference. The criterion applied mechanically: EARNS or DOES-NOT-EARN.

### Action Items
1. [x] Commit this ADR as Proposed (`9ab4da3`).
2. [x] Architect review: Accepted with the criterion amended, before any code or run.
3. [x] Change the default, update tests, full suite with integration tests (`b40a197`; 1044 passed with the Docker stack up).
4. [x] `bcheck2.yaml` committed before any run (`db92b53`); Stage 1, scoring, calibration; criterion applied: **EARNS**; result in `docs/PROGRESS.md` section 0 (`cf5878b`).

## ADR-080 - Why we continue after the pilot's NO-GO: power, sample size, and the full-matrix rule

**Status:** Accepted (amended 2026-11-07)
**Date:** 2026-11-07
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer at the architect's direction; accepted by the architect with two additions, the throughput gate and "Eva once", before any full-matrix data.
**Scope:** whether the full matrix runs after the pilot's NO-GO, and if so on which split, how many series (N), how many repeats (R), the family size (C) the sample size is planned for, and the pre-registered rule for RQ1 and RQ4. The matrix itself (faults x rates x detectors x mitigations) is left to the MATRIX v2 ADR.
**Number:** reserved for this question by `docs/PROGRESS.md` section 5 (b) since `be661e7`; written after ADR-081 and ADR-082, so it sits after them in the log.

> **Written before any full-matrix data exists.** No pipeline run and no scoring was done for this ADR. The power calculation reads the committed pilot tables (`a387c78`) and re-analyses the B-check and bcheck2 runs and scores already on disk with the repo's own `analyze.py`, into the session scratchpad; the per-series totals reproduce the recorded ones (bcheck 16 / 3 and 4 / 4; bcheck2 26 / 15 / 26). Nothing under "Decision" is built or run.

### Context (measured, with commits)

- **Pilot verdict NO-GO** (`a387c78`), under the rule fixed on 2026-11-03 before viewing: per detector, under `none`, a condition is REAL if `excess_over_floor > 0`, `ci_low > 0` and `p_holm < 0.05` in `effect.csv` (floor `u10-clean-eo`). No condition was REAL for any detector. Lowest `p_holm` 0.161: zscore-point, dup5-eo and dup5-alo (raw p 0.0322, the 10,000-permutation estimate of the exact 2/64 = 0.03125).
- **Holm family size in `effect.csv`: C = 5.** Each of its 21 (detector, mitigation) families holds the five non-floor conditions clean-alo, crash-alo, crash-eo, dup5-alo, dup5-eo; 5 x 0.0322 = 0.161.
- **Floor: 0 pipeline errors everywhere** (every detector, every mitigation, all 5 repeats).
- **Repeat spread ~0.** In `repeats.csv` 119 of 126 rows have a pipeline-error SD of exactly 0, the other 7 at most 0.71 (errors summed over the 10 series). Per series: 7 of 1,260 (condition, detector, mitigation, series) cells differ between repeats at all; mean within-series repeat variance 0.0013 against a mean between-series variance of series means of 0.4756.
- **What the pilot could reach.** zscore-point dup5 had excess in 6 of 10 series; with every excess >= 0 the minimum attainable two-sided sign-flip p is then 2/2^6 = 2/64. Under Holm with C = 5 the bar is p < 0.01, which needs at least 8 series with excess (2/2^8 = 0.0078). **At N = 10 the pilot could call a condition REAL only if at least 8 of 10 series showed it, whatever the size of the excess.** EXPERIMENTS.md's "2/1024" assumed all 10 series differ.
- **Point-level effects exist on Tuning** (motivation, not proof: Tuning only, one repeat, no floor run).
  - B-check (`77eefe7`): zscore-point late10 16 errors in 3 of 10 series, stall10 4 in 2 of 10.
  - bcheck2 (config `db92b53`, result `cf5878b`): zscore-point on 14 fresh series, late10 26 errors in 5 of 14, stall10 15 in 5 of 14, dup5 26 in 10 of 14.

### Power calculation (computed; code and output in the session scratchpad)

**Method.**
- Per (detector, condition) under `none`: per-series excess over the floor, averaged over repeats, exactly as `against_floor` computes it. bcheck and bcheck2 have no floor run, so their excess is errors - 0, taking the floor at the pilot's measured 0.
- Each simulation draws N series with replacement from the observed per-series excess vector. It then decides with the code that writes `effect.csv`: `paired_test` against the floor (sign-flip, 10,000 permutations, seed 0; bootstrap 95 % interval, 2,000 resamples). REAL if excess > 0, `ci_low` > 0 and `p_holm` < 0.05.
- **Holm across C conditions.** The other C - 1 conditions in the family are taken as null at p = 1, as every all-zero pilot condition was. The target then ranks first and `p_holm` = min(1, C * p). This is the conservative case: if the others are real too, Holm relaxes, down to p < 0.05.
- **Sims:** 10,000 per cell, for N in {20, 30, 40, 60, 80} and C in {5, 10, 20}.

**Observed per-series excess under `none`** (n series, prevalence = share with excess > 0, values in descending order with zeros dropped):

| # | source | detector | condition | n | prevalence | sum | non-zero values |
|---|---|---|---|---|---|---|---|
| 8 | pilot | zscore | dup5-alo | 10 | 0.30 | 8.2 | 4.2, 3, 1 |
| 9 | pilot | zscore | dup5-eo | 10 | 0.30 | 8 | 4, 3, 1 |
| 11 | pilot | zscore-point | crash-alo | 10 | 0.20 | 1.6 | 1, 0.6 |
| 13 | pilot | zscore-point | dup5-alo | 10 | 0.60 | 18 | 10, 3, 2, 1, 1, 1 |
| 14 | pilot | zscore-point | dup5-eo | 10 | 0.60 | 18 | 10, 3, 2, 1, 1, 1 |
| 15 | bcheck | zscore | late10 | 10 | 0.10 | 3 | 3 |
| 16 | bcheck | zscore-point | late10 | 10 | 0.30 | 16 | 13, 2, 1 |
| 17 | bcheck | zscore | stall10 | 10 | 0.30 | 4 | 2, 1, 1 |
| 18 | bcheck | zscore-point | stall10 | 10 | 0.20 | 4 | 3, 1 |
| 19 | bcheck2 | zscore-point | dup5 | 14 | 0.71 | 26 | 17, 1 (x9) |
| 20 | bcheck2 | zscore-point | late10 | 14 | 0.36 | 26 | 20, 2, 2, 1, 1 |
| 21 | bcheck2 | zscore-point | stall10 | 14 | 0.36 | 15 | 7, 4, 2, 1, 1 |

No observed excess is negative. **Zero in every series** (power 0 by construction; the pilot gives no evidence these effects exist at all): chronos-bolt-tiny on all five pilot conditions; zscore clean-alo, crash-eo, crash-alo; zscore-point clean-alo, crash-eo.

**Simulated power, P(REAL)**, each cell C = 5 / 10 / 20:

| # | effect | N = 20 | N = 30 | N = 40 | N = 60 | N = 80 |
|---|---|---|---|---|---|---|
| 8 | pilot zscore dup5-alo | 0.23 / 0.11 / 0.04 | 0.72 / 0.57 / 0.41 | 0.94 / 0.89 / 0.80 | 1.00 / 1.00 / 0.99 | 1.00 / 1.00 / 1.00 |
| 9 | pilot zscore dup5-eo | 0.22 / 0.11 / 0.05 | 0.72 / 0.57 / 0.41 | 0.94 / 0.89 / 0.80 | 1.00 / 1.00 / 0.99 | 1.00 / 1.00 / 1.00 |
| 11 | pilot zscore-point crash-alo | 0.03 / 0.01 / 0.00 | 0.24 / 0.12 / 0.06 | 0.56 / 0.41 / 0.27 | 0.93 / 0.87 / 0.79 | 0.99 / 0.99 / 0.94 |
| 13 | pilot zscore-point dup5-alo | 0.98 / 0.94 / 0.87 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 |
| 14 | pilot zscore-point dup5-eo | 0.98 / 0.94 / 0.87 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 |
| 15 | bcheck zscore late10 | 0.00 / 0.00 / 0.00 | 0.01 / 0.00 / 0.00 | 0.04 / 0.02 / 0.00 | 0.25 / 0.14 / 0.07 | 0.56 / 0.42 / 0.18 |
| 16 | bcheck zscore-point late10 | 0.23 / 0.11 / 0.05 | 0.72 / 0.57 / 0.41 | 0.94 / 0.89 / 0.80 | 1.00 / 1.00 / 0.99 | 1.00 / 1.00 / 1.00 |
| 17 | bcheck zscore stall10 | 0.23 / 0.11 / 0.05 | 0.72 / 0.57 / 0.42 | 0.94 / 0.89 / 0.80 | 1.00 / 1.00 / 0.99 | 1.00 / 1.00 / 1.00 |
| 18 | bcheck zscore-point stall10 | 0.03 / 0.01 / 0.00 | 0.24 / 0.13 / 0.06 | 0.57 / 0.41 / 0.28 | 0.93 / 0.87 / 0.79 | 0.99 / 0.99 / 0.94 |
| 19 | bcheck2 zscore-point dup5 | 1.00 / 1.00 / 0.99 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 |
| 20 | bcheck2 zscore-point late10 | 0.42 / 0.26 / 0.14 | 0.89 / 0.80 / 0.67 | 0.99 / 0.98 / 0.95 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 |
| 21 | bcheck2 zscore-point stall10 | 0.42 / 0.26 / 0.14 | 0.90 / 0.81 / 0.68 | 0.99 / 0.97 / 0.94 | 1.00 / 1.00 / 1.00 | 1.00 / 1.00 / 1.00 |

**Smallest grid N with power >= 0.8** (C = 5 / 10 / 20):
- 20 / 20 / 20: #13, #14, #19.
- 30 / 30 / 40: #21.
- 30 / 40 / 40: #20.
- 40 / 40 / 40: #9, #16, #17.
- 40 / 40 / 60: #8. Its 0.80 at N = 40, C = 20 is just under the line; #9's just over.
- 60 / 60 / 80: #11, #18.
- **Not reached at N <= 80 for any C: #15, zscore late10** (prevalence 0.10; power 0.42 at N = 80, C = 10). It is **not detectable at this budget**.

**Why only prevalence matters here (DERIVED, checked).** Every observed excess is >= 0. The sign-flip p is then exactly 2 / 2^k, where k is the number of series with excess, and `ci_low` > 0 holds whenever k is large enough to pass. So a condition is REAL iff k >= k_min, with k_min = 8, 9, 10 for C = 5, 10, 20, and the size of the excess does not enter. Power is then P(Binomial(N, prevalence) >= k_min).
- This closed form matches the simulation to within 0.10 in every cell.
- The largest gaps are at C = 20. There, at k = 10, the exact p 0.00195 is close enough to the bar 0.0025 that the code's 10,000-permutation estimate sometimes crosses it. The simulated value, which is what the analysis would do, is the one reported.

**Minimum detectable prevalence** (DERIVED from the closed form: the smallest share of series with excess at which power reaches 0.8, any excess size). It does not depend on the prevalences estimated above:

| N | C = 5 | C = 10 | C = 20 |
|---|---|---|---|
| 20 | 0.469 | 0.519 | 0.568 |
| 30 | 0.322 | 0.357 | 0.392 |
| 40 | 0.245 | 0.272 | 0.299 |
| 60 | 0.166 | 0.184 | 0.202 |
| 80 | 0.125 | 0.139 | 0.153 |

**RQ4, supplementary** (zscore-point, `caas-pt-PS` minus the baseline per series, the same decision code with the signs reversed; 2,000 sims per cell, fewer than RQ1's). Power at N = 40 / 60 / 80, C = 10:
- **dup5 (bcheck2):** vs `none` 1.00 / 1.00 / 1.00; vs `point-reorder` 1.00 / 1.00 / 1.00.
- **late10 vs `none`, bcheck:** 0.89 / 1.00 / 1.00.
- **late10 vs `none`, bcheck2:** 0.68 / 0.94 / 0.99. One series is worse under CAAS, so the closed form above does not apply.
- **No difference in any series, so nothing to detect:** late10 vs `point-reorder` and stall10 vs either baseline.
- **Not used:** window-level CAAS. The pilot's `paired.csv` rows for it were not used here.

**Limits of this calculation, stated now.**
1. **Small samples behind the prevalences.** They come from 10 or 14 Tuning series, bcheck and bcheck2 with one repeat. 95 % Clopper-Pearson intervals: 1/10 0.003-0.445; 2/10 0.025-0.556; 3/10 0.067-0.652; 6/10 0.262-0.878; 5/14 0.128-0.649; 10/14 0.419-0.916. The power table treats the observed distributions as true. The minimum-detectable-prevalence table is the statement that does not.
2. **Eva may differ from Tuning.** Its families include LTDB, NEK, SMD and SVDB, which are absent from Tuning's 24 passing series.
3. **The floor is assumed to be 0.** That was measured in the pilot only. A non-zero floor on Eva would put negative differences into the test and lower power.
4. **Effects are measured at one rate each:** 5 % duplicates, 10 % late, 10 % stall, crashes at 2 per hour. The MATRIX v2 rates may differ.
5. **Throughput at N = 60 is untested.** Series replay concurrently, and bcheck2's 14 series took 343-347 s per run at 20x. Whether 60 run through the same laptop Flink setup without lost records is for MATRIX v2 and the scale harness to show. Stage 2 cost grows linearly with N.

### Decision

- **Continue to the full matrix.** The pilot's NO-GO stays on record unchanged. It reads "not detected at this size": at N = 10 and C = 5, no effect present in fewer than 8 of 10 series could pass.
- **Split.** Final effect claims (RQ1, RQ4) are tested **once** on Eva (ADR-071), specifically TSB-AD-U-Eva, the benchmark's curated 350-series list. 159 of them pass the pilot's selection rule, across 14 families. The rule is the first labelled anomaly at or after the training span and before the 6,000-point cut; the same computation gives 24 on Tuning, matching ADR-082. Tuning (24 passing series) is for tuning only.
- **N = 60 series**, chosen by the pilot's rule on Eva, stratified by family, seeded, and listed in the MATRIX v2 ADR before any run.
  - Proposed allocation: one per family, then the remaining 46 in proportion to each family's other passing series (largest remainder), drawn at random within each family from a recorded seed.
  - That gives IOPS 4, LTDB 2, MSL 3, NAB 7, NEK 2, OPPORTUNITY 8, SED 1, SMAP 6, SMD 1, SVDB 1, TODS 1, UCR 9, WSD 5, YAHOO 10.
  - Why 60: at N = 60 and C <= 10, every observed effect with prevalence >= 0.2 has power >= 0.87, and the minimum detectable prevalence is 0.184. N = 40 leaves the two prevalence-0.2 effects (#11, #18) at 0.41. N = 80 is the alternative below.
- **C <= 10 conditions per Holm family.** The sample size is planned for this. The MATRIX v2 ADR keeps every RQ1 (detector, mitigation) family at 10 or fewer non-floor conditions, or re-runs this calculation for its C before any run. At C = 20, #11 and #18 fall to 0.79.
- **R = 2.**
  - Why not more: within-series repeat variance (0.0013) is under 0.3 % of between-series variance (0.4756), and 119 of 126 pilot rows had a repeat SD of 0. The test averages repeats per series, so further repeats add almost nothing to it.
  - Why not 1: repeats are not identical (G-21; 7 of 1,260 pilot cells changed, for example `142_MSL` zscore-point crash-alo 1, 1, 0, 0, 1). Late and stall faults have one repeat so far, so their spread is unmeasured, and two repeats measure it on every new condition.
- **Pre-registered rule, RQ1**, per detector under `none`, the same as the pilot: a fault condition is REAL if `excess_over_floor > 0`, `ci_low > 0` and `p_holm < 0.05`, with Holm within each (detector, mitigation) family, against a faultless floor configured exactly like the reference.
- **Pre-registered rule, RQ4**, per (condition, detector): CAAS against each baseline, paired by series on pipeline-induced errors (averaged over repeats), sign-flip test, Holm across the baselines within that (condition, detector), as `paired.csv` groups them.
  - CAAS beats a baseline if the mean difference (CAAS - baseline) < 0, `ci_high < 0` and `p_holm < 0.05`. The interval condition was added to mirror RQ1; the architect kept it at acceptance.
  - CAAS loses to a baseline if the same holds with the signs reversed, and that is reported with the same prominence.
- **Listed now as not detectable at N = 60** (C <= 10, power < 0.8). A null on any of these is reported as "not detected at this size", never as "no effect":
  - Any effect present in fewer than about 18 % of series (C = 10; 16.6 % at C = 5).
  - Of the observed effects, #15 zscore late10 (prevalence 0.10, power 0.14).
  - Every cell that was zero in all series in the pilot, so has no power estimate at all: chronos-bolt-tiny under dup5, crash and clean-alo; zscore under crash and clean-alo; zscore-point under crash-eo and clean-alo.
  - If MATRIX v2 needs C > 10, #11 and #18 join this list.
- **Throughput gate**, decided before the smoke:
  - Before the full matrix, one clean 60-series smoke at 20x (exactly-once, `drop`).
  - Pass = observations == sends, 0 restores, job RUNNING, `windows_incomplete` == 0 (`run_meta.json` `export`).
  - If it fails, Stage 1 runs the 60 series in batches of 15, each batch with its own clean reference and floor. The per-series analysis is unchanged.
- **Eva once.** All Eva conditions run in one matrix. A run may be redone only if it fails the infrastructure completeness check (ADR-075, ADR-076), never because of a result.
- **Left to the MATRIX v2 ADR:** the faults, rates, detectors and mitigations, and the 60 series themselves.

**Amendment (architect, 2026-11-07, before any full-matrix data).** Accepted with N = 60, C <= 10, R = 2, the curated TSB-AD-U-Eva list, the stratified allocation and the RQ4 `ci_high < 0` condition kept as drafted. Two additions:
- the throughput gate, including its batch-of-15 fallback, fixed before the smoke runs;
- "Eva once", so a result can never be the reason to redo an Eva run.

### Options Considered

#### Option 1: continue as above, N = 60, R = 2, C <= 10, Eva once (chosen)
**Pros:** every observed effect except #15 reaches 0.8 power, and a null has a stated meaning (the minimum detectable prevalence). Two repeats measure repeat noise on new conditions. **Cons:** caps each family at 10 conditions. The effects are estimated from small Tuning samples (limit 1).

#### Option 2: N = 80, allowing C up to 20
**Pros:** #11 and #18 reach 0.94 at C = 20, and the minimum detectable prevalence falls to 0.139-0.153. **Cons:** a third more pipeline load per run, at a throughput that is already untested at 60. It draws 80 of the 159 passing Eva series. #15 still stays below 0.8. **Not chosen.** If MATRIX v2 needs more than 10 conditions per family, this calculation is re-run before any run.

#### Option 3: N = 40
**Rejected:** #11 and #18 reach only 0.41 at C = 10, and the minimum detectable prevalence is 0.272.

#### Option 4: stop and publish the pilot as a null
**Rejected:** at N = 10 and C = 5 the pilot could not pass any effect present in fewer than 8 of 10 series. B-check and bcheck2 show point-level effects in 20-71 % of series, which N = 10 cannot certify. Publishing it as "no effect" would overstate it.

#### Option 5: continue on Tuning only
**Rejected (ADR-071):** Tuning carried every design look so far (pilot, B-check, bcheck2, ADR-081, ADR-082). Only 24 of its series pass the selection rule, under N = 40 even if reuse were allowed.

#### Option 6: more repeats instead of more series
**Rejected:** the variance is between series, not between repeats (0.4756 against 0.0013). The unit of the test is the series, and the p-value depends on how many series show the effect, which repeats cannot change.

### Consequences
- **Easier:** a full-matrix null now has a stated size ("not detected at this size" means prevalence below about 18 % at C = 10). The decision rule and N are fixed before any Eva data exists.
- **Harder:** MATRIX v2 must fit each family into 10 conditions or redo this calculation. Eva can be looked at only once.
- **Cost:** each run replays 60 series instead of 10 or 14, and each condition runs 2 times instead of the pilot's 5.
- **Found while drafting:** `paired()` in `vigil.pifa.analysis` picks the CAAS setting by the prefix `caas-PAS`, so point-level CAAS (`caas-pt-PS`) gets no `paired.csv` rows. The scratch analyses of bcheck and bcheck2 wrote an empty `paired.csv`. RQ4 cannot be read for point detectors until this is fixed (action item 4). No code is changed by this ADR.

### Validation plan
- The power script and its output stay in the session scratchpad until review. On acceptance they are committed under `experiments/pifa/` so the table can be re-run from the repo: inputs are the committed pilot CSVs and the bcheck and bcheck2 runs and scores; seeds are fixed.
- MATRIX v2 states its C per family and, if C > 10, the re-run power table, before any run.
- The throughput gate's smoke runs, and is judged by the pass condition above, before the full matrix.

### Action Items
1. [x] Commit this ADR as Proposed (`dd8c909`).
2. [x] Architect review: Accepted with two additions (throughput gate, Eva once), before any full-matrix data.
3. [ ] MATRIX v2 ADR: conditions with C <= 10 per family (or a re-run calculation), and the 60 Eva series listed by the rule, stratified and seeded, before any run.
4. [x] Fix `paired()` to include point-level CAAS (`caas-pt-PS`), with a test, before the full matrix is analysed (`9944743`; bcheck2's `paired.csv` now has its six `caas-pt-PS` rows).
5. [x] On acceptance, commit the power script under `experiments/pifa/` (`1e5923c`, `experiments/pifa/power/`; re-run output byte-identical to the original).
6. [ ] Throughput gate: the clean 60-series smoke at 20x, judged by its pass condition, before the full matrix.

## ADR-083 - MATRIX v2: the full matrix on 60 Eva series, its Holm families, its cost, and the code freeze before it

**Status:** Accepted (amended 2026-11-08)
**Date:** 2026-11-08
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer at the architect's direction; accepted by the architect with amendments, below, before any Eva data.
**Scope:** the full matrix that ADR-080 left open: series, conditions, detectors, mitigations, repeats, the Holm family of every test, the cost, and what must be built and frozen before Eva runs. N, R, C <= 10, the split, the RQ1 and RQ4 rules, the throughput gate and "Eva once" are ADR-080's and are not reopened here.
**Number:** next free after ADR-082.

> **Design only.** No pipeline run, no scoring, and no analysis of any Eva data was done for this ADR. Committed with it: the series pick (`c134b2b`) and the throughput-gate config (`d1936ac`, not run). `full.yaml` is not written; the condition and run counts below come from `run_matrix.py plan` on a draft config kept in the session scratchpad.

### Context (measured)

- **ADR-080** (`6bb7da7`) fixed:
  - the sample: N = 60 series from the curated TSB-AD-U-Eva list, R = 2, and C <= 10 conditions per (detector, mitigation) Holm family;
  - the decision rules for RQ1 and RQ4;
  - the throughput gate and "Eva once".
- **The pick** (`c134b2b`, `experiments/pifa/power/pick_eva60.py`):
  - **Pool:** 159 passing Eva series in 14 families.
  - **Allocation:** reproduces ADR-080's: IOPS 4, LTDB 2, MSL 3, NAB 7, NEK 2, OPPORTUNITY 8, SED 1, SMAP 6, SMD 1, SVDB 1, TODS 1, UCR 9, WSD 5, YAHOO 10.
  - **Determinism and fit:** two runs give the same list. All 60 load through `select_series` with none excluded; all are univariate, 1,073 to 6,000 points; none is in Tuning.
  - **Load:** one run replays **280,129 readings**, 5.3x the pilot's 52,874, over the same 300 s of replay at 20x.
- **Stage 1 time** per pipeline run is flat across the sizes measured so far:
  - pilot, 10 series: 341-357 s;
  - bcheck2, 14 series: 339-346 s;
  - a derived crash run: 2-3 s.
- **For RAW detectors three baselines collapse into `none`.**
  - **By construction:** `_ReaderWindowed._score` gives a point detector the forwarded readings that survive the mitigation's filter, and `reader-windows`, `allowed-lateness` and `fixed-delay` filter nothing (`mitigations.py:305-310`).
  - **Measured:** in the pilot, zscore-point under `reader-windows` equals `none` in 350 of 350 per-series cells.
  - **The gate is different:** it does suppress point rows (271 in one series), but it also equalled `none` in 350 of 350 pilot cells. That is a measurement, not a construction, so it stays.
- **Stage 2 is a cartesian product today.** `matrix.py` makes one task per detector x mitigation, so `point-reorder` would be paired with the window detectors, where it raises by design.
- **The analysis code today:**
  - `against_floor` tests every condition in an analysis against one named floor, pairing by series id only.
  - `paired()` puts every other setting into CAAS's Holm group, the ablation's own variants included.

### Decision

**1. Series** (`experiments/pifa/power/eva60.txt`, rule and seed in ADR-080 and `pick_eva60.py`):
`002_NAB_id_2_WebService_tr_1500_1st_4106`, `014_NAB_id_14_WebService_tr_500_1st_1045`, `015_NAB_id_15_Synthetic_tr_1007_1st_2787`, `018_NAB_id_18_Facility_tr_500_1st_669`, `019_NAB_id_19_Facility_tr_1007_1st_1171`, `020_NAB_id_20_Synthetic_tr_1007_1st_2679`, `024_NAB_id_24_Synthetic_tr_1007_1st_2787`, `039_WSD_id_11_WebService_tr_1746_1st_1846`, `058_WSD_id_30_WebService_tr_1136_1st_1236`, `094_WSD_id_66_WebService_tr_3309_1st_3914`, `106_WSD_id_78_WebService_tr_3363_1st_3463`, `139_WSD_id_111_WebService_tr_1701_1st_1801`, `140_MSL_id_1_Sensor_tr_530_1st_630`, `141_MSL_id_2_Sensor_tr_500_1st_550`, `144_MSL_id_5_Sensor_tr_1525_1st_4590`, `191_SMD_id_14_Facility_tr_4596_1st_4696`, `222_LTDB_id_7_Medical_tr_3618_1st_3718`, `223_LTDB_id_8_Medical_tr_4456_1st_4556`, `236_SED_id_3_Medical_tr_3740_1st_3840`, `251_SVDB_id_15_Medical_tr_5421_1st_5521`, `263_IOPS_id_4_WebService_tr_3482_1st_3582`, `266_IOPS_id_7_WebService_tr_4010_1st_4110`, `272_IOPS_id_13_WebService_tr_3442_1st_3542`, `274_IOPS_id_15_WebService_tr_4591_1st_4691`, `281_NEK_id_5_WebService_tr_500_1st_974`, `284_NEK_id_8_WebService_tr_500_1st_976`, `295_TODS_id_9_Synthetic_tr_1250_1st_2046`, `313_UCR_id_11_Sensor_tr_2827_1st_4711`, `344_UCR_id_42_Sensor_tr_2851_1st_5365`, `364_UCR_id_62_Sensor_tr_2833_1st_5988`, `396_UCR_id_94_Medical_tr_1875_1st_5607`, `400_UCR_id_98_Environment_tr_2046_1st_5391`, `401_UCR_id_99_HumanActivity_tr_1671_1st_5920`, `405_UCR_id_103_Sensor_tr_2827_1st_5988`, `436_UCR_id_134_Medical_tr_1875_1st_4526`, `499_UCR_id_197_Environment_tr_2046_1st_5703`, `532_SMAP_id_2_Sensor_tr_2075_1st_5550`, `534_SMAP_id_4_Sensor_tr_1968_1st_4370`, `536_SMAP_id_6_Sensor_tr_2160_1st_5600`, `539_SMAP_id_9_Sensor_tr_1857_1st_4270`, `546_SMAP_id_16_Sensor_tr_2117_1st_4770`, `548_SMAP_id_18_Sensor_tr_2094_1st_5600`, `551_YAHOO_id_1_Synthetic_tr_500_1st_893`, `562_YAHOO_id_12_Synthetic_tr_500_1st_893`, `570_YAHOO_id_20_Synthetic_tr_500_1st_658`, `649_YAHOO_id_99_WebService_tr_500_1st_1386`, `657_YAHOO_id_107_WebService_tr_500_1st_1260`, `658_YAHOO_id_108_Synthetic_tr_500_1st_893`, `689_YAHOO_id_139_WebService_tr_500_1st_1073`, `755_YAHOO_id_205_Synthetic_tr_500_1st_893`, `780_YAHOO_id_230_Synthetic_tr_500_1st_893`, `797_YAHOO_id_247_Synthetic_tr_500_1st_893`, `843_OPPORTUNITY_id_2_HumanActivity_tr_808_1st_908`, `847_OPPORTUNITY_id_6_HumanActivity_tr_808_1st_908`, `849_OPPORTUNITY_id_8_HumanActivity_tr_1100_1st_1200`, `850_OPPORTUNITY_id_9_HumanActivity_tr_895_1st_995`, `854_OPPORTUNITY_id_13_HumanActivity_tr_1477_1st_1577`, `861_OPPORTUNITY_id_20_HumanActivity_tr_2085_1st_2185`, `865_OPPORTUNITY_id_24_HumanActivity_tr_2085_1st_2185`, `867_OPPORTUNITY_id_26_HumanActivity_tr_808_1st_908`.

**2. Matrix.** 6,000-point cut, 1 s interval, 20x, seed 20261011, R = 2, a clean reference per repeat (exactly-once, no faults, the run's own late policy).

*Primary block*: `late_policy: drop`. 10 conditions, 9 tested against the floor.

| condition | fault | delivery mode | why this mode |
|---|---|---|---|
| `clean-eo` | none | exactly-once | **the floor**, configured as the reference |
| `dup1`, `dup5`, `dup10` | 1 / 5 / 10 % of readings re-sent by the producer, gap uniform 0-20 s | exactly-once | without a crash both modes deliver the same, so the floor's mode isolates the fault |
| `late5`, `late10` | 5 / 10 % late, delay exponential, scale 9 s, min 6 s | exactly-once | as above |
| `stall5`, `stall10` | source stalls of 60 s over 5 / 10 % of the sources' span | exactly-once | as above |
| `crash-alo` | this pipeline's recorded crash, 2 per hour (derived, ADR-066/077) | at-least-once | the one fault where the mode matters: it re-delivers 3.0 s of readings |
| `clean-alo` | none | at-least-once | the confound check: delivery mode alone |

- **Not in the matrix:** `crash-eo`. Exactly-once re-delivers nothing (ADR-066), and the pilot measured 0 excess for every detector.
- **Why the faulted conditions run under exactly-once:** bcheck and bcheck2, the source of ADR-080's prevalences, ran at-least-once. The pilot's dup5 under the two modes differed by at most 0.2 errors summed over 10 series (zscore 8 vs 8.2; zscore-point 18 vs 18).

*Secondary block*: `late10` under `late_policy: rescore` and `buffer` (allowed lateness 30 s), each with its own floor (`clean-eo` under that policy). It is its own Holm family and is reported separately from RQ1.

*Detectors:* `zscore` (aggregate), `zscore-point` (raw), `chronos-bolt-tiny` (sequence).

*Mitigations, by input level*:

| mitigation | zscore, chronos-bolt-tiny | zscore-point |
|---|---|---|
| `none` | yes | yes |
| `reader-windows` | yes | **cut**: equals `none` by construction |
| `dedup-perfect`; `dedup-ttl` (60 s); `dedup-content` (30 s) | yes | yes |
| `gate` | yes | yes |
| `allowed-lateness` (30 s); `fixed-delay` (10 s) | yes | **cut**: equal `none` by construction |
| `point-reorder` | no (raises) | yes |
| `caas`, default (`caas-PAS` / `caas-pt-PS`) | yes | yes |
| `caas` with protect off (`protect` / `point_protect` false) | yes, ablation only | yes, ablation only |

- **CAAS ablation, point:** decided from two scoring directories (P3 on and off), covering the 2^3 grid over P1, P2 and P3.
- **CAAS ablation, window** (amended): **not a full factorial**. All on, each single component off (P, A, S, v2-A, v2-C), and all off.
  - S needs its own scoring directory (protect is scoring-level).
  - v2-A needs one too, because it changes the completeness that protection reads (ADR-079).
  - So window CAAS has three scoring directories per detector: {S on, A on}, {S on, A off}, {S off}.
- **Scoring directories per detector:** 11 for zscore and chronos-bolt-tiny (10 before ADR-079's acceptance), 8 for zscore-point.
- **Parameters** are the pilot's values or the code defaults, with nothing tuned on Eva. CAAS uses the setting frozen by the Tuning sweep (section 5, item 7).

**3. Holm families and their C.** Every family is at or under ADR-080's C <= 10 once the three analysis changes below are made.

| test | family | members | C |
|---|---|---|---|
| RQ1 (`effect.csv`, floor `clean-eo`) | per (detector, mitigation), primary block | dup1, dup5, dup10, late5, late10, stall5, stall10, crash-alo, clean-alo | **9** |
| late policies | per (detector, mitigation), secondary block | late10-rescore vs its floor, late10-buffer vs its floor | **2** |
| RQ4 (`paired.csv`, default grid) | per (condition, detector): zscore, chronos-bolt-tiny | CAAS vs none, reader-windows, 3 dedups, gate, allowed-lateness, fixed-delay | **8** |
| RQ4 | per (condition, detector): zscore-point | CAAS vs none, 3 dedups, gate, point-reorder | **6** (9 without the cut) |
| CAAS ablation, window (amended twice) | per (condition, detector): zscore, chronos-bolt-tiny | CAAS (all on: P, A, S, v2-A) vs each single component off (P, A, S, v2-A) and vs all off; was 6 with v2-C, until ADR-084's amendment below | **5** |
| CAAS ablation, point | per (condition, detector): zscore-point | CAAS (all on) vs its 7 ablated variants (2^3 over P1, P2, P3) | **7** |

**Flags: what would break C <= 10 if the matrix ran on today's code.** All three fixes go on the build list (section 5).
- **(i) The secondary block leaks into the primary family.** In one analysis, `against_floor` would test the four secondary conditions against `clean-eo` too, giving C = 13 and comparing across late policies. Fix: a floor per late policy, and a Holm family per (detector, mitigation, block).
- **(ii) The ablation inflates RQ4.** Read through today's `paired()`, the ablation pass would put the ablated settings beside the baselines, giving C = 14 for window detectors (8 + 6) and 13 for zscore-point (6 + 7). Fix: the ablation pass compares CAAS only with its own variants, and the window grid is the one-off design above.
- **(iii) Duplicate tests in zscore-point's RQ4 family.** Keeping the three collapsed mitigations would add three copies of the CAAS-vs-`none` test, for C = 9, still under 10. The cut is proposed because a duplicated test only multiplies the Holm correction.

**No power re-run is needed.** C = 9 lies between ADR-080's C = 5 and C = 10 columns, so the minimum detectable prevalence at N = 60 is between 0.166 and 0.184.
- **Rates with no Tuning estimate:** dup1, dup10, late5 and stall5. A null on any of them is reported as "not detected at this size".
- **Still listed as not detectable:** ADR-080's #15, zscore late10.

**4. Cost estimate.** Measured inputs are named; everything scaled is an estimate.

| item | normal | batches-of-15 fallback | basis |
|---|---|---|---|
| Stage 1 runs | 34 (32 pipeline, 2 derived) | 136 (128 pipeline, 8 derived) | `run_matrix.py plan` on the draft; the fallback is 4 batches, each with its own references and floors |
| Stage 1 time | ~3.1 h (plan's bound 3.0 h) | ~12.3 h | 32 or 128 runs x ~345 s, measured at 10 and 14 series. That 60 series also take ~345 s is what the gate tests |
| Throughput gate | 2 runs, ~12 min | -- | `gate60.yaml`, plan bound 0.2 h |
| Stage 2 tasks | 30 with per-level mitigation lists (36 as today's cartesian product) | same | |
| chronos-bolt-tiny (CPU fp32) | 13.3 M units; **3.1-51 h** model time over 11 tasks | same: equal run-series count | see below |
| zscore-point (CPU) | ~35 min | same | bcheck2 on this laptop: 19 s for 168 (run, mitigation, series) cells, so 16,320 cells x 0.113 s x 1.13 for longer series |
| zscore (CPU) | under an hour, **not measured** | same | 20,400 cells with about a tenth of zscore-point's units each; z-score has no scorer timer |
| Disk: runs | ~0.5 GB | ~0.5 GB | 2.8 MB per pilot run x 5.3 x 34 |
| Disk: scores | ~4.8 GB | ~4.8 GB | per-detector pilot sizes x 5.3 x 34/35, per-directory counts; point-CAAS directories 1.8x `none` (bcheck2) |
| Docker / Kafka volumes | **not measured** | | Docker was not running |

**chronos-bolt-tiny in detail.**
- **Units:** 0.95 M per baseline directory and 1.9 M per CAAS directory (8 baseline and 3 CAAS directories), from 34 runs x 5.3 x the pilot's 5,283 units per run (CAAS has two versions per window).
- **Rate:** the pilot's scorer timer on Explorer CPU (`scores/_logs/pilot`) gave 0.85 ms per unit for 5 of 7 tasks and 13.7 ms for `reader-windows`. Why `reader-windows` is 15x slower is not known.
- **Note (non-blocking, architect):** find out why `reader-windows` is about 15x slower per unit. `shards: 3` covers either rate, so the freeze does not wait for it.
- **Per task:** up to 3.6 h, or 7.2 h for a CAAS directory, in the high case. That is over the pilot's 3 h SLURM limit, so Stage 2 should use `shards: 3`; tasks resume where they stopped anyway.
- **Not logged:** wall time for any task.
- **GPU:** fp16 agreement was checked on a V100 at `4a11fd8` (median relative difference 0.00025, rank correlation 0.999998), but GPU throughput was never measured, so no GPU-hours figure is given.

**5. Code freeze. Eva runs once, at one frozen commit.** Every Stage 1 run records that commit (`run_meta.json` `git_sha`) and refuses a dirty tree. Every Stage 2 task scores from a `git archive` of it. Under ADR-080, a run is redone only at that commit and only for an infrastructure failure. **Built before the freeze:**
1. **CAAS v2 A + C (ADR-079), under option A only:** switches, tests, then ADR-079's Tuning ablation and stall sweep, with K and `cadence_max_cv` frozen by its criteria.
2. **The Task 2 coefficient fix: DEFERRED** (architect, 2026-11-08). The v1 coefficients are kept.
   - The mismatch is reported as a limitation: the duplicate term is about 2x the derived inflation, and the missing-reading term raises tau with no null inflation to correct (`docs/PIFA_PREP_NOTES.md` section 8, item 1).
   - Nothing is built for it before the freeze.
3. **The `confluent_kafka` import made lazy, and the package pinned in `requirements-bench.txt`.** Stage 2 on Explorer imports it through `matrix` -> `stage1` -> `pipeline_run`.
4. **Retry logging for the pre-run topic probe.**
5. **Per-level mitigation lists in the matrix `score` section** (section 2). Without them Stage 2 has 36 tasks: 2 raise (`point-reorder` on the window detectors), 3 repeat `none`, and 1 repeats zscore-point's default CAAS (the A-off directory, which a point detector ignores).
6. **The three analysis changes** in section 3: a floor per late policy with a family per block; an ablation family limited to CAAS variants, with a one-off window grid that includes the v2 switches; and, only if the gate fails, a floor matched per batch.
7. **The Tuning sensitivity sweep (ADR-071),** with its rule unchanged.
   - `configs/sensitivity.yaml` predates the matrix format and names `chronos-bolt-small`. It is rewritten for this matrix's detectors before the sweep runs.
   - Point-level settings (`horizon_ms`) are added to it.
   - The defaults stay unless beaten by ADR-071's rule.
8. **The fp16 check for chronos-bolt-tiny, re-run at the frozen commit,** if Stage 2 uses a GPU. CPU fp32, as in the pilot, needs no check.
9. **Not code, but before Eva:**
   - the equivalence check (B-12), since if 20x and 1x are not equivalent the matrix's speed changes (kept on this list by the architect);
   - the throughput gate, run at the frozen commit;
   - `full.yaml` committed, with its `plan` output;
   - Explorer's environment check at the frozen commit.

**Option A or B, for the architect to decide.**
- **(A) Build CAAS v2 A + C first, then freeze.**
  - v2 enters only if it meets ADR-079's Tuning acceptance criteria.
  - If it fails them, it is reported as a negative result, with its switches kept for the ablation as P2 was. The freeze then goes ahead with v1, decided by those criteria, never by Eva.
- **(B) Freeze with CAAS v1.** v2 becomes future work.

**Chosen: (A)** (architect, 2026-11-08). The recommendation, as drafted:
1. **Eva once leaves no second chance.** Under (B), v2 can never get an Eva evaluation in this paper; any later v2 claim is Tuning-only.
2. **Under v1, two of the nine primary conditions are predictable now.** stall5 and stall10 for the window detectors: v1's completeness is blind to stalls by construction (B-check: all 80 short windows reported completeness 1.0, and 355 windows never fired). Spending the one Eva look on a result already predictable from Tuning is a waste.
3. **(A)'s scope is bounded:** ADR-079 already has a pre-registered Tuning plan and criteria.

Costs of (A):
- **Time:** a build, a Tuning ablation and a sweep before the freeze, against the PVLDB dates in `docs/PROGRESS.md` section 5 (f). No duration is estimated here.
- **A remaining gap:** even v2 A + C cannot see windows that never fire (ADR-079's Option 2, B, is not in this freeze).

**6. Throughput gate.** `experiments/pifa/configs/gate60.yaml` (`d1936ac`), drafted and **not run**:
- the 60 series, clean, exactly-once, `drop`, 20x, one repeat; two pipeline runs, the reference and `eva60-clean-eo`;
- the pass rule is ADR-080's, quoted in its header, with where each counter is read;
- to be run at the frozen commit.

**Amendments (architect, 2026-11-08, before any Eva data).**
- **Accepted as drafted:** the delivery modes, the RAW cut, the families and the cost section.
- **Option A is chosen:** CAAS v2 A + C (ADR-079) is built first, then the freeze.
- **The window CAAS ablation is not a full factorial.** It is all on against each single component off (P, A, S, v2-A, v2-C), plus all off, so C = 6. The point ablation is unchanged at C = 7.
- **The Task 2 coefficient fix is deferred:** v1 coefficients kept, the mismatch reported as a limitation.
- **The equivalence check (B-12) stays on the pre-freeze list.**
- **A non-blocking note** to investigate the `reader-windows` rate.

**Amendment (2026-11-08, from ADR-079's acceptance).** Window CAAS needs three scoring directories per detector, not two, because v2-A changes the update gate. The counts that follow changed:
- scoring directories per window detector: 10 -> 11;
- Stage 2 tasks: 28 -> 30 (cartesian product 33 -> 36);
- chronos-bolt-tiny: 11.4 M -> 13.3 M units, and 2.7-43 h -> 3.1-51 h of model time;
- scores on disk: ~4.6 -> ~4.8 GB.

**Amendment (architect, 2026-11-08, before any Eva data).** Where the Eva run runs:
- **Stage 1 on this laptop,** overnight; ~3.1 h by section 4, or ~12.3 h under the batch fallback.
- **Stage 2 on Explorer** under SLURM, as in the pilot (ADR-078).
- **The Apptainer spike is dropped.** It is not needed for either stage.

**Amendment (architect, 2026-11-08, after ADR-084's result).** CAAS v2's A entered the freeze on
its fresh test (ADR-084, `308e458`) and is on by default (`df84516`); C stays off, a negative
result twice.
- **The default window CAAS is `caas-PASK`.** It is RQ4's CAAS side for zscore and
  chronos-bolt-tiny; zscore-point keeps `caas-pt-PS`.
- **The window ablation on Eva** is all on (P, A, S, v2-A) against each single component off,
  plus all off: **C = 5** (section 3's table). v2-C is out of the ablation; its switch stays, off.
  - The one-off grid on the build list (section 5, item 6) has these six settings, with v2-A
    as its only v2 switch.
- **Window CAAS scoring directories per detector: still 3,** {S on, A on}, {S on, A off} and
  {S off}.
  - {S on, A on} serves all on, P off and adaptive off.
  - {S on, A off} serves v2-A off.
  - {S off} serves S off and all off, since its rows carry both completeness values.
- **No count changes:** 11 scoring directories per window detector, 30 Stage-2 tasks,
  13.3 M chronos-bolt-tiny units (3.1-51 h of model time), and ~4.8 GB of scores, as in the
  previous amendment.

### Options Considered

#### Option 1: the matrix above, with RAW redundancies cut and the analysis changes made (chosen)
**Pros:** every family is at C <= 10; each test is asked once; the late-policy block cannot contaminate RQ1. **Cons:** three analysis changes and one matrix change to build before the freeze.

#### Option 2: the faulted conditions under both delivery modes
**Rejected in this draft:** 21 conditions and 46 pipeline runs (plan on the draft) for a factor the pilot measured as inert without a crash. The RQ1 family would also reach C = 16.

#### Option 3: keep `reader-windows`, `allowed-lateness` and `fixed-delay` for zscore-point
**Not chosen:** C = 9 is still allowed, but three of the nine tests would repeat the CAAS-vs-`none` test, at the cost of 3 more Stage-2 tasks.

#### Option 4: include `crash-eo`
**Rejected:** it re-delivers nothing by design (ADR-066), and the pilot measured 0 excess everywhere.

#### Option 5: (B) freeze with CAAS v1
**Not chosen** (section 5).

### Consequences
- **Easier:** the full matrix is fully specified, with option A chosen. Its families, costs and pass rules are written down before any Eva data exists.
- **Harder:** the build list (section 5) stands between this ADR and the Eva run. Under (A) it includes a new CAAS component and its Tuning validation.
- **Cost:** a few laptop hours of Stage 1 and up to about 51 Explorer CPU hours for chronos-bolt-tiny. If the gate fails, Stage 1 grows to about 12 h.
- **Risk:**
  - The gate may fail at 5.3x the pilot's read rate. The fallback is fixed, so a failure costs time, not a decision.
  - Four of the nine primary conditions have no prevalence estimate.

### Validation plan
- `run_matrix.py plan` on the committed `full.yaml` reproduces the counts above: 14 conditions x 2 repeats, 34 Stage-1 runs, 30 Stage-2 tasks once per-level lists exist.
- Each analysis change gets a test that fails on today's code:
  - a secondary condition is not in the primary family;
  - the window ablation family has 6 members and the point ablation family 7;
  - zscore-point's RQ4 family has 6.
- The gate runs at the frozen commit and is judged by ADR-080's rule before any `full.yaml` run.

### Action Items
1. [x] Commit this ADR as Proposed (`a214f73`, with `deb0587`).
2. [x] Architect review: Accepted with amendments (option A; the one-off window ablation; the coefficient fix deferred), before any Eva data.
3. [ ] Build list (section 5), each item with tests; full suite.
4. [ ] Freeze: tag the commit; equivalence check; the gate; `full.yaml` and its plan; Explorer environment check.
5. [ ] Eva: Stage 1, Stage 2, calibrate, analyse, once.

## ADR-084 - CAAS v2-A alone: a fresh, pre-registered test of the cadence-based wait

**Status:** Accepted (amended 2026-11-08)
**Date:** 2026-11-08
**Deciders:** the architect (Vaishnavi Chaughule). Drafted by the implementer at the architect's direction; accepted by the architect with amendments, below, before any run.
**Scope:** whether ADR-079's A, without C, enters the freeze (ADR-083), decided by a fresh test on series that played no part in any CAAS choice. Code: none. A and C are built (`cacb564`); this only chooses which switches the test judges.
**Number:** next free after ADR-083.

> Nothing under "Decision" is run. The 48 series are picked and committed (`358672c`); no pipeline run, scoring or analysis has touched them. The 24-series pick drafted first (`dc83fbb`) was never run and is superseded.

### Context (measured)

**ADR-079's Tuning validation** (`5d7ca2c`; config `45525bc`; evaluation `b51b49e`) was a **NEGATIVE RESULT** for v2 = A + C (`caas-PASKL`):
- **Passed, both window detectors:**
  - (1) 0 additional interior windows flagged incomplete on the clean reference;
  - (2) 97.9 % of stall-shortened windows flagged;
  - (3) 0 anomalies added to the pipeline-missed ones.
- **Failed, both:** (4).
  - zscore was worse on stall10 (11 -> 16), late10 (9 -> 11) and stall10-120s (7 -> 14).
  - chronos-bolt-tiny was worse on stall10-120s (14 -> 19).

**The four cells** on the same runs (E summed over 24 series; v1 / K = A only / L = C only / KL = A + C):

| condition | zscore | chronos-bolt-tiny |
|---|---|---|
| dup5 | 4 / 4 / 4 / 4 | 2 / 2 / 2 / 2 |
| late10 | 9 / 9 / 11 / 11 | 3 / 3 / 3 / 3 |
| stall5 | 7 / 3 / 13 / 7 | 7 / 4 / 9 / 5 |
| stall10 (60 s) | 11 / 6 / 22 / 16 | 8 / 3 / 13 / 2 |
| stall10-15s | 0 / 0 / 2 / 0 | 1 / 1 / 0 / 0 |
| stall10-30s | 4 / 1 / 11 / 0 | 2 / 1 / 3 / 0 |
| stall10-120s | 7 / 9 / 11 / 14 | 14 / 12 / 18 / 19 |

- **C raised E,** almost entirely through false alarms.
- **A alone (K)** was lower than or equal to v1 on every condition except zscore stall10-120s (7 -> 9). Summed over the stall runs: zscore 29 -> 19, chronos-bolt-tiny 32 -> 21.

**A alone is chosen AFTER seeing these Tuning results.**
- The K column was computed alongside the judged one, but nobody pre-registered it.
- Reading a winner off it would be choosing a setting on the data that measured it.
- So A alone gets a fresh test, decided by a rule fixed before any of its runs, as ADR-082 did for P1 + P3 after ADR-081's dev result.
- **What the Tuning numbers can and cannot show:** they show only that the choice is plausible; they are not evidence for it. A fresh test can fail.

**Tuning is exhausted for this question.** ADR-079's validation used all 24 TSB-AD-U Tuning series that pass the pilot's selection rule.

### Decision

**v2 = A on, C off: `caas-PASK`** (`expected_from_cadence` true, `late_penalty_only_incomplete` false).
- C stays a switch, off, reported as a negative result (ADR-079).
- No parameter changes: K = 120 and `cadence_max_cv` = 0.1.

**Fresh data:** 48 series from TSB-AD-U **Eva-Full minus the curated Eva list**, picked by `experiments/pifa/power/pick_fresh48.py` (`358672c`):
- **Pool:** Eva-Full 822, curated Eva 350, the difference 472. 173 of them pass the pilot's selection rule, in only **three families**: UCR 23, WSD 47 and YAHOO 103.
- **Allocation:** **16 per family**, equal rather than proportional, so no family dominates.
- **Draw:** random within each family, seed 20261011, prefix `vigil-pifa-fresh48`.
- **Disjointness, proven by the script's own output:** 0 overlap with the 60 Eva series (`eva60.txt`), 0 with the curated Eva list, 0 with Tuning, and 0 with caas_v2_val's 24 series.
- **Fit:** all 48 load through `select_series` with none excluded. They are univariate, 1,420 to 6,000 points, **215,012 points in all**, about twice the 108,056 readings per run of the Tuning validation.
- **The series:**
  `031_WSD_id_3_WebService_tr_826_1st_926`, `042_WSD_id_14_WebService_tr_3015_1st_3115`, `051_WSD_id_23_WebService_tr_3919_1st_5154`, `062_WSD_id_34_WebService_tr_3371_1st_3471`, `065_WSD_id_37_WebService_tr_3451_1st_3551`, `066_WSD_id_38_WebService_tr_3320_1st_3420`, `078_WSD_id_50_WebService_tr_2449_1st_2549`, `080_WSD_id_52_WebService_tr_1538_1st_1638`, `090_WSD_id_62_WebService_tr_2281_1st_2381`, `096_WSD_id_68_WebService_tr_1341_1st_1441`, `098_WSD_id_70_WebService_tr_3575_1st_3675`, `104_WSD_id_76_WebService_tr_3047_1st_3147`, `115_WSD_id_87_WebService_tr_2252_1st_2352`, `120_WSD_id_92_WebService_tr_2329_1st_2429`, `126_WSD_id_98_WebService_tr_657_1st_757`, `136_WSD_id_108_WebService_tr_3414_1st_3514`, `324_UCR_id_22_Medical_tr_1875_1st_5865`, `328_UCR_id_26_Medical_tr_1913_1st_3474`, `335_UCR_id_33_Medical_tr_1875_1st_4526`, `353_UCR_id_51_Medical_tr_1875_1st_3198`, `359_UCR_id_57_Medical_tr_1913_1st_3474`, `383_UCR_id_81_Medical_tr_1875_1st_3198`, `397_UCR_id_95_Medical_tr_1830_1st_4675`, `398_UCR_id_96_Medical_tr_1913_1st_3474`, `403_UCR_id_101_Medical_tr_1875_1st_4187`, `410_UCR_id_108_Medical_tr_1875_1st_4187`, `469_UCR_id_167_Medical_tr_1875_1st_4187`, `481_UCR_id_179_Medical_tr_1900_1st_5684`, `484_UCR_id_182_Medical_tr_1875_1st_5759`, `486_UCR_id_184_Medical_tr_1875_1st_5607`, `512_UCR_id_210_HumanActivity_tr_1671_1st_2764`, `524_UCR_id_222_Medical_tr_1875_1st_5865`, `563_YAHOO_id_13_Synthetic_tr_500_1st_623`, `587_YAHOO_id_37_Synthetic_tr_500_1st_623`, `597_YAHOO_id_47_Synthetic_tr_500_1st_623`, `611_YAHOO_id_61_Synthetic_tr_500_1st_623`, `616_YAHOO_id_66_Synthetic_tr_500_1st_623`, `620_YAHOO_id_70_Synthetic_tr_500_1st_658`, `626_YAHOO_id_76_WebService_tr_500_1st_883`, `630_YAHOO_id_80_WebService_tr_500_1st_631`, `650_YAHOO_id_100_Synthetic_tr_500_1st_623`, `656_YAHOO_id_106_Synthetic_tr_500_1st_658`, `663_YAHOO_id_113_Synthetic_tr_500_1st_658`, `673_YAHOO_id_123_Synthetic_tr_500_1st_893`, `674_YAHOO_id_124_WebService_tr_500_1st_514`, `730_YAHOO_id_180_Synthetic_tr_500_1st_623`, `744_YAHOO_id_194_Synthetic_tr_500_1st_658`, `786_YAHOO_id_236_Synthetic_tr_500_1st_623`.

**Runs:** the same as caas_v2_val, only the series differ.
- **Conditions:** floor `clean-eo`; `stall5` and `stall10` (60 s); `late10`; `dup5`; the stall-duration sweep at 10 % with 15, 30 and 120 s stalls.
- **Pipeline:** exactly-once, `drop`, 20x, R = 1.
- **Detectors and scoring:** zscore and chronos-bolt-tiny under `none` and CAAS with A off and A on, decided by `--grid caas-v2`.
- **Config:** `experiments/pifa/configs/caas_v2a_fresh.yaml`, committed before any run.
- **Evaluation:** `experiments/pifa/caas_v2/caas_v2_eval.py --matrix caas_v2a_fresh --v2 K`, the same code that judged ADR-079.

**Criterion** (ADR-079's, verbatim, with only the bracketed substitutions: the runs are the fresh ones, and v2 is A on, C off):
> On the [fresh] validation runs, v2 ([A on, C off: caas-PASK]) "enters the freeze" if ALL of:
> (1) clean reference: 0 additional interior windows flagged incomplete (series edges reported separately);
> (2) stall runs: >= 80% of short interior windows flagged incomplete at fire time (ground truth from faults.parquet, evaluation only; v1 = 0%);
> (3) v2 adds 0 pipeline-missed anomalies vs v1, summed over all validation runs;
> (4) E(v2) <= E(v1) on every condition, AND E(v2) < E(v1) summed over the stall runs (if E(v1) = 0 there: "no effect to remove", not judged; then (1)-(3) decide).
> False alarms in every 2x2 cell reported, not judged. Otherwise v2 is reported as a negative result, switches kept, freeze goes ahead with v1.

**How it is applied.**
- **ADR-079's three confirmed readings carry over unchanged** (accepted):
  - "the validation runs" are the four conditions plus the sweep's 15, 30 and 120 s runs;
  - "the stall runs" are `stall5`, `stall10` and those three sweep runs;
  - the criterion is applied per window detector, and v2 enters only if all four parts hold for both zscore and chronos-bolt-tiny.
- **The parenthetical "v1 = 0%"** is kept verbatim as ADR-079 wrote it. On Tuning, v1 actually flagged 30.6 % of short windows. Part (2) judges v2 only, so this changes nothing.
- **E** is summed over the 48 series. No change of any kind after a result.

**If it fails:** the freeze goes ahead with v1 (ADR-083's fallback), and A is reported as a negative result too. Both switches stay, off.

**If it passes:** one commit turns `expected_from_cadence` on by default before the freeze, and C stays off. ADR-083 is then amended:
- **Window ablation on Eva:** all on (P, A, S, v2-A) against each single component off, plus all off. C = 5, down from 6.
- **Scoring directories:** three per window detector, unchanged.

If it fails, ADR-083's window ablation returns to v1's components (C = 4) and to two scoring directories per window detector. Either way, the ADR-083 amendment is written after this result, by the architect's decision.

**Amendment (architect, 2026-11-08, before any run).**
- **48 fresh series, 16 per family,** not 24 picked proportionally (UCR 4, WSD 7, YAHOO 13). The 24-series pick (`dc83fbb`) is superseded and was never run.
- **Accepted as drafted:** v2 = A alone, the three readings carried over, the criterion verbatim (including "v1 = 0%"), the one-off ADR-071 exception, and the three-family limit.
- **Added:** the near-duplicate threat to validity (Limits, item 4).

### Options Considered

#### Option 1: a fresh, pre-registered test of A alone on Eva-Full minus Eva (chosen)
**Pros:** the choice made after the Tuning result is tested on series it never saw; the series are disjoint from the full matrix's Eva series; the code and criterion are unchanged. **Cons:** the pool has three families, not Tuning's ten; it uses benchmark series outside Tuning to decide a CAAS setting (the ADR-071 exception below).

#### Option 2: adopt A alone from the Tuning cells
**Rejected:** a setting read off the results that measured it (ADR-071's danger; ADR-082's precedent).

#### Option 3: freeze with v1 now and drop A
**Not chosen.** A's Tuning cells are a plausible lead, and a fresh test costs a few laptop hours. It remains the outcome if the fresh test fails.

#### Option 4: re-test on the Tuning series
**Rejected:** the choice was made on them.

### Consequences
- **Easier:** A either enters the freeze on evidence it did not choose, or is recorded as a second negative result.
- **Harder:** one more Stage 1 and scoring pass before the freeze.
  - Stage 1: 9 pipeline runs, ~350 s each if, as so far, a run's time does not grow with its series.
  - Scoring: about twice caas_v2_val's 18 min of CPU, for twice the readings.
- **Limits:**
  1. **Three families,** now balanced at 16 each. A pass shows A holds on UCR, WSD and YAHOO series it was not chosen on; it does not show it generalises beyond them.
  2. **Different series lengths:** 215,012 points against the Tuning validation's 108,056 readings per run. E counts are not comparable across the two tests, only within each.
  3. **The 120 s stalls** were A's one weak condition on Tuning (zscore 7 -> 9). Part (4) fails if that repeats.
  4. **Near-duplicates (threat to validity, architect).**
     - **Across the boundary:** Eva-Full minus Eva may hold near-duplicates of curated Eva series; YAHOO's synthetic series are alike.
     - **Within the 48:** several UCR series share their training length and first anomaly, such as three at `tr_1913_1st_3474` and three at `tr_1875_1st_4187`. So the 48 are fewer independent series than their count.
     - **Mitigation:** A has no tuned parameters (K and `cadence_max_cv` were fixed before any code). The test decides only whether A is on or off, so whatever it learns from a near-duplicate is one bit, not a fitted value.
- **ADR-071 exception (accepted by the architect, one-off).** ADR-071 keeps CAAS choices on the Tuning split. This test decides a CAAS setting on Eva-Full minus Eva instead, because Tuning is exhausted for the question. No series of the curated Eva list, on which ADR-083's final claims are made once, is touched, so ADR-071's purpose holds; its letter does not, for this one test.

### Validation plan
- `configs/caas_v2a_fresh.yaml` committed before any run, with this criterion verbatim in its header.
- Stage 1 on this laptop, with every run checked: observations == sends, 0 restores. Then the Docker stack stopped (volumes kept).
- Scoring (CPU fp32), then calibration on its own reference.
- `caas_v2_eval.py --matrix caas_v2a_fresh --v2 K`, plus `analyze.py --grid caas-v2` as a cross-check of every cell.
- The result in `docs/PROGRESS.md` section 0: ENTERS FREEZE or NEGATIVE RESULT, with the per-part table.

### Action Items
1. [x] Commit this ADR as Proposed (`afae6a7`).
2. [x] Architect review: Accepted (amended 2026-11-08), with 48 balanced series and the near-duplicate threat, before any run.
3. [x] `caas_v2a_fresh.yaml` committed before any run (`9369f27`); Stage 1, scoring, calibration; the criterion applied mechanically: **ENTERS FREEZE** (`308e458`), all four parts for both window detectors; the result in PROGRESS.
4. [x] Then ADR-083 amended for the outcome (window ablation and scoring directories); if A passes, one commit turning `expected_from_cadence` on by default before the freeze. Done: the default in `df84516`, and the ADR-083 amendment (window ablation C = 5, three scoring directories, counts unchanged).

## ADR-085 - Eva Stage 1 runs on Explorer at 1x real time under Apptainer; accelerated replay is retired for Eva

**Status:** Accepted (architect, 2026-11-18). Drafted by the implementer at the architect's direction, before any 5x scoring or analysis and before any Eva run.
**Date:** 2026-11-18
**Deciders:** the architect (Vaishnavi Chaughule).
**Scope:** where and at what replay speed Eva's Stage 1 runs, and what must pass first. Eva's series, conditions, repeats, Holm families and "Eva once" are ADR-080's and ADR-083's and are not reopened. Stage 2 scoring on Explorer is ADR-078's and is unchanged.
**Number:** next free after ADR-084.

> **Design only.** No Eva run exists. No 5x run had been scored or analysed when this was committed: the B-12 5x verdict is computed after this ADR precisely so that the verdict cannot influence the pre-registration.

### Context (measured)

- **B-12 at 20x failed** (`fe116fe`, protocol EXPERIMENTS.md section 6 item 4 as amended by `837dc37`). Every detection-facing quantity passed -- alerts per series identical at every repeat, disposition fractions within 0.25 pp, `completeness_mean` within 0.11 pp -- while **`watermark_lag_mean_ms` failed under all three conditions** (+378 ms against a 125 ms margin under dup5, +439 against 152 under late5, +199 against 246 with p 0.34 under stall10) and **`late_count` failed under late5 and stall10**.
- **The cause is not an unscaled constant.** Diagnosis in PROGRESS: PyFlink holds the watermark until the current bundle ends, and a fixed wall-clock overhead of about 8-14 ms at bundle ends makes the watermark wait three or more bundle cycles far more often at 20x (dup5 4 % to 23 %, late5 8.5 % to 27 %, stall10 11 % to 26 %), which accounts for about 60 % of the gap. Dividing the one processing-time constant that had been missed, the replay producer's `linger.ms` (ADR-058 amendment, `c4e8108`), did not close it.
- **The 5x arm could not be run under comparable conditions.** The laptop's Docker VM grows to about 7 GB to serve a job on a 16 GB host whose desktop baseline is 6.7-7.8 GB, so host memory available during a run is 0.88-1.8 GB, where the 1x and 20x arms ran with 3.1-3.6 GB. Three sessions produced 11 of the 16 5x runs; every stop was a host memory condition, never a pipeline fault, and every run that completed passed `check_complete`.
- **1x is affordable on a cluster and not on this laptop.** Eva's series are cut at `max_points: 6000` at `interval_ms: 1000`, so one run is **6,000 s of event time: 300 s at 20x, 100 min at 1x**. Eva Stage 1 is **34 runs, 32 through the pipeline and 2 derived** (ADR-083). Serially that is about 53 h; one run per node makes it about 2 h of wall clock plus queue.
- Explorer already carries this project's Stage 2 (ADR-078): `~/vigil-pifa-code`, `/scratch/$USER/vigil-pifa/`, `EXPLORER_HOST` / `EXPLORER_USER` / `EXPLORER_CPU_PARTITION` from `.env`, SLURM arrays, one ssh session per step. It has no Docker; Apptainer is the container runtime.

### Decision

1. **Eva Stage 1 runs on Explorer at `speedup: 1`, real time.** `full.yaml` is set to 1 at the freeze. Each pipeline run gets its own single-node Kafka (KRaft, broker and controller in one process, as `docker-compose.yml` configures it) and its own Flink JobManager and TaskManager, inside one SLURM job on one node, from **Apptainer images converted from the images this project already uses**: `apache/kafka:3.9.1` and `vigil/flink:1.20.1-py` (built from `flink:1.20.1-scala_2.12-java17` with python3, `apache-flink==1.20.1` and the `flink-sql-connector-kafka:3.3.0-1.20` fat JAR). The job's software is the same software, converted, not reimplemented.
2. **Accelerated replay is retired for Eva.** No Eva number depends on ADR-058's time scaling. ADR-058 stays in the codebase and keeps its other uses -- laptop smoke runs, the recorded crash traces, and any later laptop work -- but it is out of the path of every headline result. B-12 therefore no longer selects Eva's speed; see (5).
3. **One partition and one node type for every Eva run**, named in the frozen sbatch and not varied; a run that lands anywhere else is not an Eva run. **`run_meta` records the node's identity per run**: `SLURM_JOB_ID`, `SLURM_ARRAY_TASK_ID`, `SLURMD_NODENAME`, the partition, and the CPU model from `/proc/cpuinfo`. Heterogeneous hardware inside one partition is the risk this exists to make visible.
4. **A blocking environment check before any Eva run.** The pilot series are replayed at 1x on Explorer and compared against **the laptop's own 1x runs of the same series**, under the B-12 machinery unchanged (`vigil.pifa.equivalence`: Welch TOST at alpha 0.05; margin two between-repeat standard deviations of the laptop arm; floors of 1 for a count and one percentage point for a fraction or a mean ratio; and **no floor for the mean watermark lag**). It **passes only if both hold**: (a) **alert incidents per series are identical**, exactly, not within a margin; and (b) **`watermark_lag_mean_ms` is equivalent within the B-12 margin**. The other B-12 quantities are computed and reported but do not gate. **If it fails, no Eva run happens**: the result is recorded and the architect decides, exactly as a failed gate does now. The check's config and its series are committed before it is run.
5. **The 20x failure and the 5x result go in the paper as pitfall P-7** -- *accelerated replay perturbs the pipeline-state signals that a completeness-aware method is about, while leaving detection-facing quantities intact* -- and are **not used to pick Eva's speed**, which this ADR picks on other grounds. P-7 is reported because it is a trap for anyone who accelerates a streaming benchmark, and because this project walked into it. The 5x verdict is computed and reported under P-7 whichever way it falls.
6. **The 5x arm's host conditions are a named threat**, already recorded in EXPERIMENTS.md section 6 item 4 (2026-11-11): the 1x and 20x arms ran with 3.1-3.6 GB of host memory available and the 5x arm with 0.88-1.8 GB, so the arms did not execute under the same conditions and the mean watermark lag is the quantity most exposed. A 5x failure on watermark lag cannot be attributed cleanly between replay speed and memory pressure; a 5x pass on it is the stronger reading, since the pressure would push the lag up rather than down. This ADR keeps that threat away from every Eva number, because Eva no longer runs at an accelerated speed.

### Alternatives rejected

- **Finish B-12 at 5x and run Eva at 5x on the laptop.** Rejected: the 5x arm cannot be made comparable after the fact (6), and the laptop demonstrably cannot hold a memory floor with a job running -- three sessions, 11 of 16 runs, every stop a host condition. Eva is 32 pipeline runs, six times B-12's remaining work, on the same host.
- **Eva at 20x on the laptop, reported as a labelled time-scaled configuration** (the branch EXPERIMENTS.md left open). Rejected: the quantities known to be perturbed -- watermark lag and late count -- are the pipeline-state signals this paper is *about*. Labelling the configuration would not stop a reviewer asking whether the completeness story is an artefact of acceleration.
- **Lower the memory floor again, or cap the Docker VM.** Rejected: both change the host environment between arms of a pre-registered comparison, which is what pre-registration exists to prevent.
- **Explorer at 20x.** Rejected: it would carry P-7 onto the headline results for no gain, since per-node parallelism makes 1x cost about 2 h of wall clock rather than 53 h.
- **Rewrite the job to avoid the bundle-end overhead.** Rejected: it is PyFlink's execution model rather than our code, and the freeze (ADR-083) exists to stop this kind of change before Eva.
- **One Kafka and Flink pair shared by all Eva jobs.** Rejected: runs would contend for one broker and one TaskManager, so a run's measured timing would depend on what else was running -- the confound this move exists to remove.

### Consequences

- **Cost and shape.** 32 pipeline runs at 100 min each; as a SLURM array with one run per node, about 2 h of wall clock plus queue, against 53 h serially. The 2 derived crash runs are computed locally from their references (ADR-077), unchanged.
- **To build before Eva** (none of it exists yet): two Apptainer definition files and their SIFs; a per-job port and directory layout on node-local scratch so concurrent array tasks cannot collide; node identity in `run_meta`; the environment-check config, its laptop 1x pilot runs, and the comparison; and `full.yaml` at `speedup: 1`. A one-node, one-run plan is drafted with this ADR under `experiments/pifa/slurm/` and `docs/EXPLORER_STAGE1.md`; **nothing in it has been executed, pushed or ssh'd.**
- **Open, for the architect, not decided here.** (a) The throughput gate `gate60.yaml` was written as a laptop gate at 20x (ADR-080's rule); with Eva on Explorer at 1x it must either be re-run there at 1x before Eva or be replaced by the environment check of (4). The conservative reading, assumed until the architect says otherwise, is that **it still applies and must be re-run on Explorer at 1x**. (b) Whether the remaining five 5x runs are finished at all, now that they cannot choose Eva's speed; they are still needed for P-7's verdict to be the pre-registered one rather than a partial one.
- **Risks.** Apptainer runs unprivileged, so Kafka and Flink must run as the user with writable binds for their data, log and checkpoint directories, and the containers cannot rely on Docker's `container_name` DNS -- addressing is by `localhost` and fixed ports inside one job's node. Explorer's compute nodes may have no outbound network, so both SIFs and every Python dependency must be staged in advance, as ADR-078's `HF_HUB_OFFLINE=1` already assumes for models. A 100-minute run needs a wall limit comfortably above it, and an array of 32 such jobs needs the partition to allow that concurrency; neither is verified yet.
- **What this does not change.** ADR-078's transport, scoring arrays and provenance; ADR-080's "Eva once" and its infrastructure-failure redo rule; ADR-083's series, conditions, repeats, families and freeze. Stage 2 still scores on Explorer from a pushed archive.

### Amendment 2026-11-19: the throughput gate is kept, and re-run on Explorer at 1x

Open item (a) above is decided by the architect: **`gate60.yaml` is kept.** It is re-run on
Explorer at `speedup: 1`, **after the environment check of (4) passes and before the freeze**,
and it is not replaced by that check. The two answer different questions. The environment
check asks whether Explorer at 1x is the same measuring instrument as the laptop at 1x, on a
series we have already measured. The gate asks whether the pipeline can carry the full 60-series
load at all without losing completeness -- ADR-080's rule, fixed before any smoke existed: every
run has observations == sends, 0 restores, the job RUNNING at the end, and
`export.windows_incomplete` == 0. A pass of one is not evidence for the other.

Order, and why: the environment check first, because the gate's result is only interpretable
once the instrument is known to be the same one; then the gate, because ADR-080 requires a pass
before the full matrix; then the freeze, because a gate pass is evidence about the pipeline it
ran, and ADR-083 requires the matrix to run at the frozen commit.

What this costs. `gate60.yaml` still reads `speedup: 20` (line 97) and its header still says
DRAFT. At 1x its two runs become 6,000 s of event time each -- about 100 min, against the 300 s
it was drafted for -- so roughly 3.4 h serially, or about 1.7 h as two one-node jobs. Setting it
to 1 and freezing the header remains part of the freeze step, not of this amendment: nothing in
the config is changed here.

What this does not change: ADR-080's pass rule and its batch-of-15 fallback are untouched, and
the gate is still Stage 1 only, scored and analysed by nothing.

Open item (b) is still open.

---

## ADR-086 - One container runtime seam in `flink_cluster`, chosen by the environment, returning argv

**Status:** accepted, 2026-11-19. Implements what ADR-085 pre-registered; the Apptainer arm has
never been executed against a real Apptainer.

**Context.** `vigil.pifa.flink_cluster` drives the cluster over two surfaces. The JobManager's
REST API works anywhere. The other is Docker, and it appears in exactly two places: `submit_job`
runs `docker exec vigil-flink-jm flink run -d -py ...`, and `fresh_taskmanager` runs
`docker stop -t 30` then `docker start` on the TaskManager. Explorer has no Docker daemon
(ADR-085), so Eva cannot run until those two places stop naming it. `fresh_taskmanager` cannot
simply be dropped on Explorer: PyFlink's Beam runner leaks direct memory in the TaskManager with
every cancelled job, and on the pilot the eighth consecutive job could not start its Python
harness at all. Every run needs a new JVM, wherever it runs. The REST URL is a second, smaller
problem: it was the constant `http://localhost:8081`, and on Explorer each array task brings up
its own JobManager on the node's shared network namespace, so that port is right for exactly one
job in thirty-two.

**Decision.**

1. **One seam, `ContainerRuntime`, with three methods** -- `exec_in_jobmanager`,
   `stop_taskmanager`, `start_taskmanager` -- and **each returns an argv list rather than running
   it**. The decision "which machine am I on" is then separable from execution, so both arms are
   testable with neither runtime installed, and the commands are asserted as data.
2. **`VIGIL_CONTAINER_RUNTIME` selects the arm, defaulting to `docker`**, so every existing
   caller and every laptop run behaves exactly as before. `DockerRuntime` reads
   `VIGIL_FLINK_JM_CONTAINER` / `VIGIL_FLINK_TM_CONTAINER` with compose's names as defaults.
   `ApptainerRuntime` **requires** `VIGIL_FLINK_JM_INSTANCE`, `VIGIL_FLINK_TM_INSTANCE` and
   `VIGIL_FLINK_TM_START` and raises naming the missing variable, as CLAUDE.md requires of
   anything configured by environment. An unrecognised value is refused, never guessed.
3. **The Apptainer recycle runs a script the job wrote.** An instance cannot be restarted from
   its name: `apptainer instance start` needs the SIF, the binds and the environment again, and
   those live in the sbatch. `stage1_one_run.sbatch` now writes that exact line to
   `$WORK/start-tm.sh`, uses it for the first start, and exports it as `VIGIL_FLINK_TM_START`, so
   the first start and every recycle are the same command by construction.
4. **`FLINK_JOBMANAGER_URL` is read per call**, through `configured_jobmanager_url()`, not bound
   at import or into a default argument. A default argument is evaluated once at function
   definition, which would have made the variable settable only before import -- a trap for both
   the sbatch and the tests. Every REST helper takes `jobmanager_url: str | None = None` and
   resolves it when called.

**Alternatives rejected.**

- **Detect the runtime by probing for a `docker` binary.** Rejected: a login node might have
  both, and silent detection turns a misconfiguration into a wrong cluster rather than an error.
- **A plugin registry or entry points.** Rejected: there are two runtimes and two call sites.
  A registry would be more machinery than the problem has.
- **Reconstruct the `apptainer instance start` line in Python** from binds and env read out of
  the environment. Rejected: it duplicates the sbatch's knowledge in a second place that cannot
  be tested against the first, and the two would drift.
- **Drop the TaskManager recycle on Explorer** and give each run a fresh node instead.
  Rejected: a run is one job on one node, so a recycle between runs within a job still has to
  work; and the leak is in the TaskManager JVM, not the host.
- **Submit jobs through the REST jar-upload endpoint instead of exec.** Rejected: it does not
  accept a PyFlink entry point the way `flink run -py` does, and changing how jobs are submitted
  before the freeze would change the thing being measured.
- **Keep the Docker names and shell out to a wrapper script for everything.** Rejected: it moves
  the seam out of the code and out of the tests into an untested shell file.

**Consequences.**

- The laptop path is unchanged by construction: with no environment set, the argv built is
  byte-for-byte what the module built before, and the three existing `fresh_taskmanager` tests
  pass untouched.
- **The Apptainer arm is argv-correct and nothing more.** Eight tests assert the commands,
  the per-call URL, and the refusal when a variable is missing; none of them has run Apptainer,
  because this machine has none. The first real exercise of it is the ADR-085 environment check,
  and that check is also the first thing that would expose a wrong entrypoint path or a bind
  that is not user-writable.
- `submit_job` lost its `container=` keyword, which no caller used, in favour of
  `runtime=`. `fresh_taskmanager` lost `container=` the same way.
- This lands before ADR-083's freeze, as ADR-085 requires of changes to frozen-path code.

---
*Living log. Supersede, don't rewrite.*
