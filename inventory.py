"""One ordered, synthetic demo on a dedicated single-partition topic."""
import argparse
from datetime import UTC, datetime
import json
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from config import read_config

TOPIC = "inventory_events"
STEPS = {"init": (0, 15), "store": (15, 16), "online": (16, 17),
         "low": (17, 18), "delivery": (18, 19)}


def scenario():
    actions = [(s, p, "INITIAL", "SYSTEM", 100)
               for s in range(1, 4) for p in range(1, 6)]
    actions.extend([(1, 1, "PURCHASE", "STORE", 60),
                    (1, 1, "PURCHASE", "ONLINE", 30),
                    (1, 1, "PURCHASE", "STORE", 1),
                    (1, 1, "DELIVERY", "WAREHOUSE", 25)])
    return [dict(event_id=f"evt-{i:06}", store_id=f"STORE-{s:03}",
                 product_id=f"SKU-{p:03}", event_type=kind, channel=channel,
                 quantity=qty)
            for i, (s, p, kind, channel, qty) in enumerate(actions, 1)]


EVENTS = scenario()


def key(event):
    return f"{event['store_id']}|{event['product_id']}".encode()


def encode(event):
    payload = dict(event, event_time=datetime.now(UTC).isoformat())
    return json.dumps(payload, separators=(",", ":")).encode()


def check(record, offset):
    event = json.loads(record.value().decode())
    if not isinstance(event, dict) or type(event.get("quantity")) is not int:
        raise ValueError("Invalid inventory event")
    timestamp = event.pop("event_time", None)
    if not isinstance(timestamp, str) or datetime.fromisoformat(timestamp).tzinfo is None:
        raise ValueError("Invalid time")
    if (record.offset() != offset or event != EVENTS[offset]
            or record.key() != key(EVENTS[offset])):
        raise ValueError("Unexpected history")
    return dict(event, event_time=timestamp)


def snapshot(reader, show=False):
    topic = reader.list_topics(topic=TOPIC, timeout=15).topics.get(TOPIC)
    if not topic or topic.error or set(topic.partitions) != {0}:
        raise RuntimeError("Expected inventory_events with one partition.")
    partition = TopicPartition(TOPIC, 0, 0)
    low, high = reader.get_watermark_offsets(partition, timeout=15)
    if low != 0 or high > len(EVENTS):
        raise RuntimeError("Unexpected offset range. Check topic history.")
    reader.assign([partition])
    deadline = monotonic() + 30
    for offset in range(high):
        record = reader.poll(max(0, deadline - monotonic()))
        if record is None or record.error() or record.value() is None:
            raise RuntimeError(f"Cannot read offset {offset}.")
        event = check(record, offset)
        if show:
            print(offset, record.key().decode(), json.dumps(event))
    return high


def publish(writer, start, end):
    for offset in range(start, end):
        event = EVENTS[offset]
        confirmed = []

        def delivered(error, message):
            if error is None:
                confirmed.append(message.offset())

        writer.produce(TOPIC, key=key(event), value=encode(event), on_delivery=delivered)
        if writer.flush(25) or confirmed != [offset]:
            raise RuntimeError("Delivery uncertain or unexpected offset. Inspect history.")
        print("Confirmed", offset, event["event_id"], key(event).decode())


def run(settings, step):
    reader = Consumer({**settings, "group.id": f"inventory-{uuid4()}",
                       "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        count = snapshot(reader, show=step == "consume")
    finally:
        reader.close()
    print(f"Verified {count} retained events.")
    if step == "consume":
        return
    start, end = STEPS[step]
    if count >= end:
        print("Already complete. No writes.")
        return
    if count < start:
        raise RuntimeError(f"Expected {start} prior events. Run earlier steps first.")
    writer = Producer({**settings, "enable.idempotence": True, "message.timeout.ms": 20000})
    publish(writer, count, end)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=[*STEPS, "consume"])
    parser.add_argument("--config")
    args = parser.parse_args()
    try:
        run(read_config(args.config), args.step)
    except RuntimeError as exc:
        raise SystemExit(str(exc)) from None
    except (KafkaException, OSError, ValueError, BufferError):
        raise SystemExit("Check external SASL_SSL settings, Kafka access and demo history.") from None
