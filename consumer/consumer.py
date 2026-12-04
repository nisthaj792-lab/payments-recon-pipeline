import json
import os
from datetime import datetime, timezone

import boto3
from confluent_kafka import Consumer, Producer
from dotenv import load_dotenv

load_dotenv()
S3_BUCKET = os.getenv("S3_BUCKET")
s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "ap-southeast-2"))

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "payments.transactions"
DLQ_TOPIC = "payments.dlq"
GROUP_ID = "payments-consumer-group"
OUTPUT_DIR = "data/landing"
BATCH_SIZE = 20          # write a file after this many good events
IDLE_SECONDS_LIMIT = 10  # stop after this many seconds with no new messages

VALID_CURRENCIES = {"INR"}
VALID_STATUSES = {"SUCCESS", "FAILED", "PENDING"}
VALID_CHANNELS = {"UPI", "CARD", "NETBANKING"}
REQUIRED_FIELDS = [
    "txn_id", "account_id", "merchant_id", "amount",
    "currency", "status", "channel", "event_time",
]

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,   # we commit ourselves, after a safe write
})
dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

seen_ids = set()


def validate(event):
    """Return None if the event is good, otherwise the reason it is bad."""
    for field in REQUIRED_FIELDS:
        if event.get(field) in (None, ""):
            return f"missing_field:{field}"
    if not isinstance(event["amount"], (int, float)) or event["amount"] <= 0:
        return "invalid_amount"
    if event["currency"] not in VALID_CURRENCIES:
        return "invalid_currency"
    if event["status"] not in VALID_STATUSES:
        return "invalid_status"
    if event["channel"] not in VALID_CHANNELS:
        return "invalid_channel"
    if event["txn_id"] in seen_ids:
        return "duplicate_txn_id"
    return None


def send_to_dlq(raw_value, reason):
    payload = {
        "reason": reason,
        "original": raw_value,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    dlq_producer.produce(DLQ_TOPIC, value=json.dumps(payload))
    dlq_producer.poll(0)

def write_batch(events):
    now = datetime.now(timezone.utc)
    key = (
        f"landing/date={now:%Y-%m-%d}/hour={now:%H}/"
        f"txn_{now:%Y%m%d_%H%M%S_%f}.json"
    )
    body = "\n".join(json.dumps(e) for e in events)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body.encode("utf-8"))
    print(f"Wrote {len(events)} events -> s3://{S3_BUCKET}/{key}")


if __name__ == "__main__":
    consumer.subscribe([TOPIC])
    batch = []
    good_count = 0
    bad_count = 0
    idle_seconds = 0

    print(f"Listening on {TOPIC} ...")
    try:
        while idle_seconds < IDLE_SECONDS_LIMIT:
            msg = consumer.poll(1.0)
            if msg is None:
                idle_seconds += 1
                continue
            idle_seconds = 0
            if msg.error():
                print(f"Kafka error: {msg.error()}")
                continue

            raw = msg.value().decode("utf-8")
            try:
                event = json.loads(raw)
            except json.JSONDecodeError:
                send_to_dlq(raw, "malformed_json")
                bad_count += 1
                continue

            reason = validate(event)
            if reason:
                send_to_dlq(raw, reason)
                bad_count += 1
            else:
                seen_ids.add(event["txn_id"])
                batch.append(event)
                good_count += 1

            if len(batch) >= BATCH_SIZE:
                write_batch(batch)
                dlq_producer.flush()
                consumer.commit(asynchronous=False)  # commit AFTER the write
                batch = []

        # write whatever is left at the end
        if batch:
            write_batch(batch)
        dlq_producer.flush()
        consumer.commit(asynchronous=False)
    finally:
        consumer.close()

    print(f"Done. Good events: {good_count}, sent to DLQ: {bad_count}")