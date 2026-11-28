"""Replay events from NDJSON files into a Kafka/Redpanda topic.

    python kafka/producer.py --dir data/batch_2 --topic customer.events

Keyed by customer_id so all events of one customer land on one partition (ordered per customer).
Idempotent producer + acks=all: no duplicates from producer retries. (End-to-end duplicates can
still happen via replays; Silver dedups on event_id.)
"""
import argparse
import json
import sys
from pathlib import Path

from confluent_kafka import Producer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--topic", default="customer.events")
    ap.add_argument("--bootstrap", default="localhost:9092")
    args = ap.parse_args()

    files = sorted(Path(args.dir).glob("events*.jsonl"))
    if not files:
        sys.exit(f"no events*.jsonl in {args.dir}")

    p = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True,
                  "acks": "all", "linger.ms": 20})
    errors = []

    def on_delivery(err, _msg):
        if err:
            errors.append(err)

    sent = 0
    for f in files:
        with f.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                key = str(json.loads(line).get("customer_id"))
                while True:
                    try:
                        p.produce(args.topic, key=key, value=line.encode(), on_delivery=on_delivery)
                        break
                    except BufferError:
                        p.poll(0.5)
                p.poll(0)
                sent += 1
    p.flush()
    print(f"produced {sent} messages to {args.topic}, delivery errors: {len(errors)}")
    if errors:
        sys.exit(1)


if __name__ == "__main__":
    main()
