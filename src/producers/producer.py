import json
import logging
import sys
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from kafka.config.producer_config import PRODUCER_CONFIG, TOPIC  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def publish_events(events: list[dict], topic: str = TOPIC) -> int:
    """Envoie les événements dans Kafka. Lève une erreur si un message n'est pas livré."""
    producer = Producer(PRODUCER_CONFIG)
    failures = []

    def on_delivery(err, msg):
        if err:
            failures.append(str(err))
            logger.error(f"Échec livraison: {err}")
        else:
            logger.info(f"Livré -> {msg.topic()} [partition {msg.partition()}] offset {msg.offset()}")

    for event in events:
        producer.produce(
            topic=topic,
            key=str(event["id"]).encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            callback=on_delivery,
        )
        producer.poll(0)

    remaining = producer.flush(30)
    if failures or remaining:
        raise RuntimeError(f"{len(failures)} échecs, {remaining} messages non envoyés")
    return len(events)


if __name__ == "__main__":
    publish_events([{"id": str(i), "produit": "livre", "quantite": i + 1} for i in range(5)])
