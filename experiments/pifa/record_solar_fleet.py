"""Record the live solar-fleet feed to Parquet, for multi-sensor replay.

    python experiments/pifa/record_solar_fleet.py --minutes 60 --topics inverters sites weather

Writes Datasets/solar-fleet/<name>.parquet (git-ignored, like every dataset). The feed is the
public TDengine MQTT broker configured in .env (ADR-010): QoS 0, no history, no SLA. A
recording is the only way to replay it, and the recording states how many messages arrived,
how many could not be parsed and how many were dropped from the local queue.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from pathlib import Path

from vigil.ingest.solar_feed import SolarFleetSource
from vigil.pifa.recordings import RecordedReading, source_of, write_recording
from vigil.settings import MqttSettings

OUT = Path(__file__).resolve().parents[2] / "Datasets" / "solar-fleet"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--minutes", type=float, default=60.0)
    p.add_argument("--topics", nargs="+", default=["inverters", "sites", "weather"])
    p.add_argument("--name", default=None)
    args = p.parse_args(argv)

    mqtt = MqttSettings.from_env()
    source = SolarFleetSource(mqtt.host, mqtt.port, tuple(args.topics))
    name = args.name or f"solar-{time.strftime('%Y%m%d-%H%M%S')}"
    rows: list[RecordedReading] = []
    deadline = time.time() + args.minutes * 60
    threading.Timer(args.minutes * 60 + 5, source.close).start()
    try:
        for reading in source.readings():
            topic = reading.channel.split(".", 1)[0]
            rows.append(
                RecordedReading(
                    channel=reading.channel,
                    source=source_of(reading.channel),
                    seq=reading.seq,
                    event_ts_ms=reading.event_ts_ms,
                    value=reading.value,
                    topic=topic,
                    received_wall_ms=int(time.time() * 1000),
                )
            )
            if time.time() >= deadline:
                break
    except OSError as exc:
        print(f"could not reach {mqtt.host}:{mqtt.port}: {exc}", file=sys.stderr)
        return 2
    finally:
        source.close()

    path = OUT / f"{name}.parquet"
    write_recording(rows, path)
    meta = {
        "host": mqtt.host,
        "topics": args.topics,
        "minutes": args.minutes,
        "readings": len(rows),
        "channels": len({r.channel for r in rows}),
        "devices": len({r.source for r in rows}),
        "messages_received": source.messages_received,
        "messages_unparsable": source.messages_unparsable,
        "messages_dropped": source.messages_dropped,
    }
    path.with_suffix(".json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
