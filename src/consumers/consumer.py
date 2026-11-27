import json
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from kafka.config.producer_config import CONSUMER_CONFIG, TOPIC  # noqa: E402


def consume_to_file(output_dir: str, topic: str = TOPIC, idle_timeout: float = 10.0) -> tuple[int, str | None]:
    """Lit les messages disponibles jusqu'à `idle_timeout` secondes sans nouveau message,
    les écrit dans un fichier JSONL de output_dir, puis commit les offsets."""
    consumer = Consumer(CONSUMER_CONFIG)
    consumer.subscribe([topic])
    messages = []
    last_msg = time.monotonic()
    try:
        while time.monotonic() - last_msg < idle_timeout:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())
            messages.append(json.loads(msg.value().decode("utf-8")))
            last_msg = time.monotonic()

        if not messages:
            return 0, None
        Path(output_dir).mkdir(parents=True, exist_ok=True)
        out = Path(output_dir) / f"{topic}_{time.strftime('%Y%m%d_%H%M%S')}.jsonl"
        with out.open("w", encoding="utf-8") as f:
            for m in messages:
                f.write(json.dumps(m, ensure_ascii=False) + "\n")
        consumer.commit(asynchronous=False)  # commit seulement après écriture du fichier
        return len(messages), str(out)
    finally:
        consumer.close()


if __name__ == "__main__":
    # Mode "écoute en continu" pour tester à la main
    c = Consumer({**CONSUMER_CONFIG, "group.id": "mon-groupe"})
    c.subscribe([TOPIC])
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            print(msg.value().decode("utf-8"))
            c.commit()
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
