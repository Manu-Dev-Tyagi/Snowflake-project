"""Consume a topic and micro-batch it into NDJSON files ready for scripts/load_batch.py.

    python kafka/consumer_to_files.py --out data/kafka_batches --idle-exit 15
    python scripts/load_batch.py --dir data/kafka_batches

Delivery semantics: AT-LEAST-ONCE. Offsets are committed only after a file is fully written
(write to .tmp, atomic rename, then commit). A crash between rename and commit re-delivers a
batch, which Silver absorbs by deduplicating on event_id.

In production you would replace this with the Snowflake Kafka connector / Snowpipe Streaming;
this file shows the pattern without needing extra infrastructure.
"""
import argparse
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer


def flush(buf, out_dir, seq):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    final = out_dir / f"events_kafka_{stamp}_{seq:04d}.jsonl"
    tmp = final.with_suffix(".tmp")
    tmp.write_text("\n".join(buf) + "\n", encoding="utf-8")
    tmp.rename(final)
    return final


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--topic", default="customer.events")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--group", default="snowflake-sink")
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--batch-seconds", type=float, default=30)
    ap.add_argument("--idle-exit", type=float, default=0,
                    help="exit after N seconds with no messages (0 = run forever)")
    args = ap.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    c = Consumer({"bootstrap.servers": args.bootstrap, "group.id": args.group,
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([args.topic])

    buf, seq, total = [], 0, 0
    last_flush = last_msg = time.time()
    try:
        while True:
            msg = c.poll(1.0)
            now = time.time()
            if msg is not None and not msg.error():
                buf.append(msg.value().decode("utf-8"))
                last_msg = now
            if buf and (len(buf) >= args.batch_size or now - last_flush >= args.batch_seconds
                        or (args.idle_exit and now - last_msg >= min(args.idle_exit, 5))):
                seq += 1
                path = flush(buf, out_dir, seq)
                c.commit(asynchronous=False)
                total += len(buf)
                print(f"wrote {path.name} ({len(buf)} msgs)")
                buf, last_flush = [], now
            if args.idle_exit and not buf and now - last_msg >= args.idle_exit:
                break
    except KeyboardInterrupt:
        pass
    finally:
        if buf:
            flush(buf, out_dir, seq + 1)
            c.commit(asynchronous=False)
        c.close()
    print(f"done, consumed {total} messages")


if __name__ == "__main__":
    main()
