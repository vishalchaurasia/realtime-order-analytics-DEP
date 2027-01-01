"""Order lifecycle contract v2. Monetary amounts are integer paise."""
import logging
import time
from datetime import datetime, timezone, timedelta
from uuid import UUID, uuid4, uuid5

STATES = ("placed", "confirmed", "shipped", "delivered", "cancelled")
FIELDS = set("version event_id order_id customer_id sku amount_paise sequence status event_ts".split())


def lifecycle(order, customer, sku, amount, when, cancel=False):
    path = (1, 2, 5) if cancel else (1, 2, 3, 4)
    for index, step in enumerate(path):
        yield dict(version=2, event_id=str(uuid5(order, str(step))), order_id=str(order),
                   customer_id=str(customer), sku=sku, amount_paise=amount, sequence=step,
                   status=STATES[step-1], event_ts=(when + timedelta(seconds=index)).isoformat())


def validate(e):
    if not isinstance(e, dict) or set(e) != FIELDS:
        raise ValueError("fields")
    for field in ("version", "sequence", "amount_paise"):
        if type(e[field]) is not int:
            raise ValueError(field)
    for field in ("event_id", "order_id", "customer_id"):
        if not isinstance(e[field], str) or str(UUID(e[field])) != e[field]:
            raise ValueError(field)
    step = e["sequence"]
    if (e["version"] != 2 or not 1 <= step <= 5 or e["status"] != STATES[step-1]
            or not 0 < e["amount_paise"] <= 10**12 or not isinstance(e["sku"], str)
            or not 1 <= len(e["sku"]) <= 64 or not e["sku"].isascii()
            or not e["sku"].isprintable() or not isinstance(e["event_ts"], str)):
        raise ValueError("contract")
    if not e["event_ts"].isascii() or "T" not in e["event_ts"]:
        raise ValueError("timestamp")
    ts = datetime.fromisoformat(e["event_ts"])
    if ts.tzinfo != timezone.utc:
        raise ValueError("UTC required")
    return ts


def publish(client, event):
    from kafka.errors import KafkaError
    for attempt in range(3):
        try:
            return client.send("orders_v2", key=event["order_id"], value=event).get(timeout=20)
        except KafkaError:
            logging.warning("Delivery unconfirmed for %s", event["event_id"])
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def run():
    from order_producer import PRODUCTS, create_producer
    client = create_producer()
    try:
        while True:
            order = uuid4()
            product = PRODUCTS[order.int % len(PRODUCTS)]
            customer = uuid5(UUID(int=0), str(order.int % 50))
            for event in lifecycle(order, customer, product["product_id"], product["price"] * 100,
                                   datetime.now(timezone.utc), order.int % 7 == 0):
                publish(client, event)
                time.sleep(1)
    finally:
        client.close()


if __name__ == "__main__":
    run()
