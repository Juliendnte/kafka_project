"""Consumer d'inspection : affiche les messages d'un topic avec partition / offset / clé.

N'utilise PAS les consumer groups du pipeline (groupe jetable, aucun commit) : on peut
lire sans perturber l'ingestion.

    python kafka/scripts/consumer.py fuel.prices.validated --max 5
    python kafka/scripts/consumer.py fuel.prices.dlq --max 3 --full
"""
import argparse
import json
import sys
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Consumer  # noqa: E402

from pipeline.config import KAFKA  # noqa: E402
from pipeline.kafka_io import headers_to_dict  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("topic")
    ap.add_argument("--max", type=int, default=10)
    ap.add_argument("--full", action="store_true", help="affiche le message JSON complet")
    args = ap.parse_args()

    c = Consumer({"bootstrap.servers": KAFKA.bootstrap_servers,
                  "group.id": f"inspector-{uuid.uuid4().hex[:8]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([args.topic])
    seen, per_partition, idle = 0, Counter(), 0
    try:
        while seen < args.max and idle < 10:
            m = c.poll(1.0)
            if m is None:
                idle += 1
                continue
            if m.error():
                print("ERREUR", m.error())
                continue
            idle, seen = 0, seen + 1
            per_partition[m.partition()] += 1
            key = m.key().decode() if m.key() else None
            print(f"--- partition={m.partition()} offset={m.offset()} key={key} headers={headers_to_dict(m)}")
            try:
                value = json.loads(m.value())
                if not args.full and isinstance(value, dict):
                    value = {k: value[k] for k in list(value)[:8]}
                print(json.dumps(value, indent=2 if args.full else None, ensure_ascii=False)[:3000])
            except ValueError:
                print(m.value()[:300])
    finally:
        c.close()
    print(f"\n{seen} messages lus, répartition par partition : {dict(per_partition)}")
