import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from faker import Faker

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "payments.transactions"

fake = Faker("en_IN")
producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

CHANNELS = ["UPI", "CARD", "NETBANKING"]
STATUSES = ["SUCCESS", "FAILED", "PENDING"]
ACCOUNTS = [f"ACC{1000 + i}" for i in range(20)]
MERCHANTS = [f"M{100 + i}" for i in range(10)]

sent_ids = []


def delivery_report(err, msg):
    if err is not None:
        print(f"FAILED to deliver: {err}")


def make_good_event():
    return {
        "txn_id": str(uuid.uuid4()),
        "account_id": random.choice(ACCOUNTS),
        "merchant_id": random.choice(MERCHANTS),
        "amount": round(random.uniform(10, 5000), 2),
        "currency": "INR",
        "status": random.choice(STATUSES),
        "channel": random.choice(CHANNELS),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }


def make_bad_event():
    event = make_good_event()
    kind = random.choice(
        ["duplicate", "negative_amount", "missing_merchant", "bad_currency", "late_event"]
    )
    if kind == "duplicate" and sent_ids:
        event["txn_id"] = random.choice(sent_ids)
    elif kind == "negative_amount":
        event["amount"] = -abs(event["amount"])
    elif kind == "missing_merchant":
        event["merchant_id"] = None
    elif kind == "bad_currency":
        event["currency"] = "XXX"
    elif kind == "late_event":
        old = datetime.now(timezone.utc) - timedelta(days=3)
        event["event_time"] = old.isoformat()
    return event


def send(event):
    producer.produce(
        TOPIC,
        key=event["account_id"],
        value=json.dumps(event),
        callback=delivery_report,
    )
    producer.poll(0)


if __name__ == "__main__":
    total = 50
    print(f"Sending {total} events to {TOPIC} ...")
    for i in range(total):
        # about 1 in 5 events is bad
        if random.random() < 0.2:
            event = make_bad_event()
        else:
            event = make_good_event()
            sent_ids.append(event["txn_id"])
        send(event)
        time.sleep(0.1)
    producer.flush()
    print("Done.")