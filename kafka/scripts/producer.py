"""Producer autonome : publie des messages bruts dans `fuel.prices.raw`.

Deux sources possibles :
  --from-api  --hours 24        extrait l'API sur les N dernières heures (comme le DAG)
  --from-file data/input/...    rejoue un fichier d'atterrissage (sans appeler l'API)

    python kafka/scripts/producer.py --from-api --hours 6
    python kafka/scripts/producer.py --from-file data/input/2026-11-27/raw_xxx.jsonl
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipeline.config import KAFKA  # noqa: E402
from pipeline.kafka_io import DeliveryTracker, ensure_topics, flush_or_raise, make_producer, produce_json  # noqa: E402
from pipeline.steps import extract_to_kafka  # noqa: E402


def replay_file(path: Path) -> None:
    producer, tracker = make_producer("fuel-replayer"), DeliveryTracker()
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            m = json.loads(line)
            key = str(m["station_id"]) if m.get("station_id") is not None else None
            produce_json(producer, KAFKA.topic_raw, key, m, tracker=tracker, headers={
                "correlation_id": m["correlation_id"], "run_id": m["run_id"], "source": m["source"]})
    flush_or_raise(producer, tracker)
    print(f"{sum(tracker.delivered.values())} messages publiés : {dict(tracker.delivered)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--from-api", action="store_true")
    g.add_argument("--from-file", type=Path)
    ap.add_argument("--hours", type=float, default=6)
    ap.add_argument("--inject-invalid-ratio", type=float, default=0.0)
    args = ap.parse_args()
    ensure_topics()
    if args.from_file:
        replay_file(args.from_file)
    else:
        end = datetime.now(timezone.utc).replace(microsecond=0)
        run_id = f"cli__{end:%Y%m%dT%H%M%S}"
        m = extract_to_kafka(end - timedelta(hours=args.hours), end, run_id,
                             inject_invalid_ratio=args.inject_invalid_ratio)
        print(json.dumps(m, indent=2, ensure_ascii=False))
