"""Kill the Flink TaskManager under each delivery mode and count duplicate window scores.

Needs the flink profile up and no job already running:

    docker compose up -d kafka topics
    docker compose --profile flink up -d
    python experiments/pifa/delivery_crash_check.py --mode both \
        --report-json experiments/pifa/results/delivery-crash.json

Exit status is 0 only if exactly-once delivered no duplicate window and at-least-once
delivered at least one, each after a kill that disrupted the job, landed between
checkpoints and was followed by a restore. See `vigil.pifa.delivery_check` for why the kill
is timed rather than random.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from vigil.delivery import DeliveryMode
from vigil.pifa.delivery_check import result_dict, run_crash_check
from vigil.settings import KafkaSettings


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--mode", choices=("exactly_once", "at_least_once", "both"), default="both")
    p.add_argument("--rate", type=float, default=400.0)
    p.add_argument("--channels", type=int, default=8)
    p.add_argument("--duration", type=float, default=240.0)
    p.add_argument("--hold-s", type=float, default=60.0)
    p.add_argument("--checkpoint-interval-ms", type=int, default=30_000)
    p.add_argument("--keep-topics", action="store_true")
    p.add_argument("--report-json", type=Path, default=None)
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    kafka = KafkaSettings.from_env()
    modes = (
        [DeliveryMode.EXACTLY_ONCE, DeliveryMode.AT_LEAST_ONCE]
        if args.mode == "both"
        else [DeliveryMode(args.mode)]
    )
    results = []
    for mode in modes:
        result = run_crash_check(
            mode,
            bootstrap=kafka.bootstrap,
            partitions=kafka.readings_partitions,
            rate=args.rate,
            channels=args.channels,
            duration_s=args.duration,
            hold_s=args.hold_s,
            checkpoint_interval_ms=args.checkpoint_interval_ms,
            keep_topics=args.keep_topics,
        )
        results.append(result)
        print(result.line(), flush=True)
        for note in result.notes:
            print(f"    note: {note}", flush=True)

    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(
            json.dumps([result_dict(r) for r in results], indent=2), encoding="utf-8"
        )
        print(f"report written to {args.report_json}", flush=True)

    return 0 if all(_claim_held(r) for r in results) else 1


def _claim_held(result) -> bool:
    """A run counts only if the kill disrupted the job, landed between checkpoints and was
    followed by a restore; then exactly-once must show no duplicate and at-least-once some."""
    if not (result.disrupted and result.restored_from_checkpoint and not result.notes):
        return False
    if result.mode == DeliveryMode.EXACTLY_ONCE:
        return result.duplicate_windows == 0
    return result.duplicate_windows > 0


if __name__ == "__main__":
    sys.exit(main())
