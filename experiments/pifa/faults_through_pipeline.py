"""Inject faults into a clean stream, send it through the real pipeline, and audit the result.

The Phase 2 check: faults made at the producer actually reach the detector's input through
Kafka and Flink, and what the pipeline did with each faulted reading is recorded from its
own output. Needs Kafka and the flink profile up, with no job running.

    python experiments/pifa/faults_through_pipeline.py --late-rate 0.05 --dup-rate 0.05 \
        --stall-s 60 --late-policy buffer
    python experiments/pifa/faults_through_pipeline.py --delivery-mode at_least_once \
        --kill-at-s 600

Writes experiments/pifa/runs/<run_id>/ with faults.parquet, observed.parquet,
pipeline_run.json and summary.json.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from vigil.delivery import DeliveryMode
from vigil.pifa.datasets import anchor_now
from vigil.pifa.delays import DelayDistribution
from vigil.pifa.injectors import (
    DuplicateInjector,
    LateInjector,
    StallInjector,
    clean_schedule,
    inject,
)
from vigil.pifa.observe import summarise
from vigil.pifa.pipeline_run import PipelineRunConfig, run_through_pipeline
from vigil.pifa.replay import write_ground_truth
from vigil.pifa.streams import clean_stream, write_stream_tables
from vigil.pifa.traces import FaultTrace, UpstreamCrashInjector
from vigil.settings import KafkaSettings

RUNS = Path(__file__).resolve().parent / "runs"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument(
        "--delivery-mode", choices=[m.value for m in DeliveryMode], default="exactly_once"
    )
    p.add_argument(
        "--late-policy", choices=("drop", "side_output", "buffer", "rescore"), default="drop"
    )
    p.add_argument("--allowed-lateness-ms", type=int, default=30_000)
    p.add_argument(
        "--dataset", choices=("ar1", "tsb-ad-u", "tsb-ad-m", "solar-recording"), default="ar1"
    )
    p.add_argument("--split", default="tuning", help="benchmark split (tuning|eval|eval-full|all)")
    p.add_argument("--series", action="append", default=[], help="explicit series ids")
    p.add_argument("--families", nargs="*", default=[])
    p.add_argument("--limit", type=int, default=3)
    p.add_argument("--max-points", type=int, default=0)
    p.add_argument("--max-features", type=int, default=0)
    p.add_argument("--recording", type=Path, default=None, help="solar-recording Parquet")
    p.add_argument("--channels", type=int, default=8, help="ar1 only")
    p.add_argument("--minutes", type=float, default=30.0, help="ar1 only: event-time span")
    p.add_argument("--interval-ms", type=int, default=1_000)
    p.add_argument("--speedup", type=float, default=20.0)
    p.add_argument("--late-rate", type=float, default=0.0)
    p.add_argument("--late-min-ms", type=float, default=6_000)
    p.add_argument("--late-mean-ms", type=float, default=15_000)
    p.add_argument("--dup-rate", type=float, default=0.0)
    p.add_argument("--dup-gap-max-ms", type=float, default=20_000)
    p.add_argument("--stall-s", type=float, default=0.0, help="one stall on the first channel")
    p.add_argument("--kill-at-s", type=float, action="append", default=[])
    p.add_argument(
        "--upstream-crash-trace",
        type=Path,
        default=None,
        help="replay a recorded crash trace at the producer, as an upstream stage crashing",
    )
    p.add_argument("--crashes-per-hour", type=float, default=2.0)
    p.add_argument("--no-time-scaling", action="store_true")
    p.add_argument("--checkpoint-interval-ms", type=int, default=10_000)
    p.add_argument("--seed", type=int, default=20261011)
    p.add_argument("--run-id", default=None)
    p.add_argument("--keep-topics", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    run_id = args.run_id or f"p2-{args.delivery_mode[:3]}-{args.late_policy}-{int(time.time())}"
    out_dir = RUNS / run_id
    t0 = anchor_now()
    if args.dataset == "ar1":
        data = {
            "dataset": "ar1",
            "channels": args.channels,
            "points": int(args.minutes * 60_000 / args.interval_ms),
            "interval_ms": args.interval_ms,
            "seed": args.seed,
        }
    elif args.dataset == "solar-recording":
        data = {"dataset": "solar-recording", "path": str(args.recording)}
    else:
        data = {
            "dataset": args.dataset,
            "split": args.split,
            "series": args.series,
            "families": args.families,
            "limit": args.limit,
            "max_points": args.max_points,
            "max_features": args.max_features,
            "interval_ms": args.interval_ms,
        }
    stream = clean_stream(data, t0_ms=t0)
    readings = stream.readings
    write_stream_tables(stream, out_dir)
    injectors = []
    if args.stall_s > 0:
        first_source = stream.sources[readings[0].channel]
        span = readings[-1].event_ts_ms - t0
        injectors.append(
            StallInjector(
                duration_ms=int(args.stall_s * 1000), episodes=[(first_source, t0 + span // 3)]
            )
        )
    if args.late_rate > 0:
        delay = DelayDistribution(
            "exponential", scale_ms=args.late_mean_ms - args.late_min_ms, min_ms=args.late_min_ms
        )
        injectors.append(LateInjector(rate=args.late_rate, delay=delay))
    if args.dup_rate > 0:
        gap = DelayDistribution("uniform", min_ms=0, max_ms=args.dup_gap_max_ms)
        injectors.append(DuplicateInjector(rate=args.dup_rate, gap=gap))
    if args.upstream_crash_trace is not None:
        injectors.append(
            UpstreamCrashInjector(
                FaultTrace.load(args.upstream_crash_trace), crashes_per_hour=args.crashes_per_hour
            )
        )
    result = inject(clean_schedule(readings, stream.sources.get), injectors, seed=args.seed)
    write_ground_truth(result, out_dir)

    kafka = KafkaSettings.from_env()
    config = PipelineRunConfig(
        run_id=run_id,
        delivery_mode=DeliveryMode(args.delivery_mode),
        late_policy=args.late_policy,
        allowed_lateness_ms=args.allowed_lateness_ms,
        speedup=args.speedup,
        checkpoint_interval_ms=args.checkpoint_interval_ms,
        kills_at_virtual_ms=[int(s * 1000) for s in args.kill_at_s],
        time_scaled=not args.no_time_scaling,
        keep_topics=args.keep_topics,
    )
    run, observations = run_through_pipeline(
        result.schedule,
        config,
        bootstrap=kafka.bootstrap,
        partitions=kafka.readings_partitions,
        out_dir=out_dir,
    )
    summary = summarise(observations, result.faults)
    injected_copies = Counter(
        (f.channel, f.seq, f.event_ts_ms)
        for f in result.faults
        if f.fault in ("duplicate", "upstream_crash_duplicate")
    )
    seen = Counter(o.identity for o in observations)
    # Copies beyond what the injector sent: duplication the pipeline produced by itself.
    pipeline_duplicates = sum(
        max(0, n - 1 - injected_copies.get(identity, 0)) for identity, n in seen.items()
    )
    out = asdict(summary) | {
        "data": data,
        "readings_sent": run.produced,
        "clean_readings": len(readings),
        "labelled_ranges": len(stream.labels),
        "stream_notes": stream.notes,
        "pipeline_duplicate_deliveries": pipeline_duplicates,
        "attempts_seen": sorted({o.attempt for o in observations}),
        "duplicate_score_windows": run.duplicate_score_windows,
        "score_revisions": run.score_revisions,
        "notes": run.notes,
    }
    (out_dir / "summary.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps(out, indent=2))
    return 0 if not run.notes else 1


if __name__ == "__main__":
    sys.exit(main())
