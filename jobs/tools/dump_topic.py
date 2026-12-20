"""Copy every message on the topic into files, so reconcile.py can check the topic like a folder.

Writes one file per batch_file header into --out, each row one message's value, in
partition and offset order, and messages.csv recording where each row came from:
batch_file, line (0-based within its file), partition, offset. A batch re-sent onto the
topic keeps its batch_file name, so its file holds both copies, as the topic does.

Reads to the end offsets the topic has when it starts; reads as no consumer group, so
it moves no group's position. Run it inside the spark container:

    docker compose exec spark sh -c 'cd /opt/kloudkart/jobs/tools && \\
        python3 dump_topic.py --bootstrap redpanda:9092 --out /tmp/topic_dump'
"""

import argparse
import csv
from collections import defaultdict
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

POLL_TIMEOUT_MS = 2000


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", required=True, help="e.g. redpanda:9092")
    parser.add_argument("--topic", default="shopper-events")
    parser.add_argument("--out", type=Path, required=True, help="an empty or new folder")
    args = parser.parse_args()
    if args.out.exists() and any(args.out.iterdir()):
        parser.error(f"{args.out} is not empty")
    args.out.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap, enable_auto_commit=False)
    partitions = [TopicPartition(args.topic, number)
                  for number in sorted(consumer.partitions_for_topic(args.topic))]
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)
    end = consumer.end_offsets(partitions)

    rows = defaultdict(list)
    done = {topic_partition for topic_partition in partitions if end[topic_partition] == 0}
    while len(done) < len(partitions):
        for topic_partition, messages in consumer.poll(timeout_ms=POLL_TIMEOUT_MS).items():
            for message in messages:
                if message.offset >= end[topic_partition]:
                    done.add(topic_partition)
                    continue
                headers = dict(message.headers or [])
                name = headers.get("batch_file", b"").decode("utf-8") \
                    or f"no-batch-file-partition-{topic_partition.partition}"
                rows[name].append((topic_partition.partition, message.offset,
                                   message.value.decode("utf-8")))
                if message.offset == end[topic_partition] - 1:
                    done.add(topic_partition)
    consumer.close()

    with (args.out / "messages.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["batch_file", "line", "partition", "offset"])
        for name, messages in sorted(rows.items()):
            messages.sort()
            (args.out / name).write_text("".join(value + "\n" for _, _, value in messages),
                                         encoding="utf-8")
            writer.writerows((name, line, partition, offset)
                             for line, (partition, offset, _) in enumerate(messages))
    total = sum(len(messages) for messages in rows.values())
    print(f"{total:,} messages from {len(partitions)} partitions "
          f"(end offsets {', '.join(str(end[topic_partition]) for topic_partition in partitions)}) "
          f"into {len(rows):,} batch files in {args.out}")


if __name__ == "__main__":
    main()
