# /// script
# requires-python = ">=3.10"
# dependencies = ["absurd-sdk"]
#
# [tool.uv.sources]
# absurd-sdk = { path = "../../sdks/python", editable = true }
# ///
"""Generates live Absurd traffic to watch in Habitat.

Runs a producer, a few workers and an event emitter against a database with
the Absurd schema, so that every part of Habitat has something to show:

  orders   process-order: steps, a random payment failure now and then (with
           retries), and a wait for a "shipment.packed:<order>" event.  Most
           shipments get emitted after a few seconds; some never are, so those
           orders show up under Events > Awaited until they time out.
  emails   send-email: short tasks with the odd retried SMTP failure.
  reports  build-report: larger checkpoints and a sleep in the middle.
           sync-inventory: fails most of the time, so it runs out of attempts.
  stalled  reindex: spawned, but no worker serves this queue, so its tasks pile
           up and Habitat flags the queue after five minutes.

Usage:
  uv run habitat/scripts/demo.py [--db URL] [--rate ORDERS_PER_SECOND] [--reset]
"""

from __future__ import annotations

import argparse
import os
import random
import signal
import string
import sys
import threading
import time
from datetime import datetime, timezone

from absurd_sdk import Absurd

QUEUES = ["orders", "emails", "reports", "stalled"]
RETRY = {"kind": "exponential", "base_seconds": 2, "factor": 2, "max_seconds": 30}
CUSTOMERS = ["ada", "grace", "linus", "barbara", "ken", "margaret", "dennis", "frances"]
PRODUCTS = ["keyboard", "monitor", "mouse", "dock", "cable", "headset", "webcam", "stand"]

stop = threading.Event()


class PaymentDeclined(Exception):
    pass


class SmtpError(Exception):
    pass


class UpstreamTimeout(Exception):
    pass


def log(message: str) -> None:
    stamp = datetime.now().strftime("%H:%M:%S")
    print(f"{stamp}  {message}", flush=True)


def order_id() -> str:
    return "ord_" + "".join(random.choices(string.ascii_lowercase + string.digits, k=8))


def work(seconds: tuple[float, float]) -> None:
    time.sleep(random.uniform(*seconds))


def make_app(db: str, queue: str = "orders") -> Absurd:
    """A client with every demo task registered.  Each thread gets its own,
    as a client holds one connection; workers claim from `queue`."""
    app = Absurd(db, queue_name=queue)

    @app.register_task(name="process-order", queue="orders", default_max_attempts=4)
    def process_order(params, ctx):
        step = ctx.run_step

        @step("validate")
        def validated():
            work((0.05, 0.2))
            return {"items": len(params["items"]), "total": params["total"]}

        @step("charge-card")
        def payment():
            work((0.3, 1.2))
            if random.random() < 0.12:
                raise PaymentDeclined(f"card for {params['customer']} was declined (code 51)")
            return {"payment_id": "pay_" + params["order_id"][4:], "amount": params["total"]}

        @step("reserve-inventory")
        def reservation():
            work((0.2, 0.8))
            return {"warehouse": random.choice(["fra-1", "vie-2", "lis-1"]), "items": params["items"]}

        # Most shipments are packed a few seconds later; some never are.
        shipment = ctx.await_event(f"shipment.packed:{params['order_id']}", timeout=180)

        @step("notify-customer")
        def notified():
            app.spawn(
                "send-email",
                {"to": f"{params['customer']}@example.com", "template": "order-shipped", "order": params["order_id"]},
                queue="emails",
                max_attempts=4,
                retry_strategy=RETRY,
            )
            return {"tracking": (shipment or {}).get("tracking")}

        return {"order_id": params["order_id"], "payment": payment, "warehouse": reservation["warehouse"], "notified": notified}

    @app.register_task(name="send-email", queue="emails", default_max_attempts=4)
    def send_email(params, ctx):
        work((0.05, 0.3))
        if random.random() < 0.08:
            raise SmtpError("421 4.7.0 Try again later, closing connection")
        return {"message_id": f"<{random.getrandbits(48):x}@mail.example.com>", "to": params["to"]}

    @app.register_task(name="build-report", queue="reports", default_max_attempts=2)
    def build_report(params, ctx):
        step = ctx.run_step

        @step("collect-rows")
        def rows():
            work((0.5, 1.5))
            return [
                {"day": i, "orders": random.randint(50, 500), "revenue": round(random.uniform(1e3, 1e5), 2)}
                for i in range(1, 200)
            ]

        # Rest between phases: the task shows as sleeping while it waits.
        ctx.sleep_for("cooldown", params.get("cooldown", 15))

        @step("render")
        def rendered():
            work((0.5, 1.5))
            return {"pages": len(rows) // 25 + 1, "total_revenue": round(sum(r["revenue"] for r in rows), 2)}

        return {"report": params["name"], **rendered}

    @app.register_task(name="sync-inventory", queue="reports", default_max_attempts=3)
    def sync_inventory(params, ctx):
        work((0.2, 0.6))
        if random.random() < 0.65:
            raise UpstreamTimeout(f"supplier {params['supplier']} did not answer within 30s")
        return {"supplier": params["supplier"], "updated": random.randint(1, 40)}

    return app


def producer(db: str, rate: float) -> None:
    app = make_app(db)
    pending_shipments: list[tuple[float, str]] = []
    next_report = next_sync = next_reindex = time.monotonic()
    while not stop.is_set():
        now = time.monotonic()

        oid = order_id()
        items = random.sample(PRODUCTS, k=random.randint(1, 3))
        app.spawn(
            "process-order",
            {
                "order_id": oid,
                "customer": random.choice(CUSTOMERS),
                "items": items,
                "total": round(random.uniform(20, 900), 2),
                "placed_at": datetime.now(timezone.utc).isoformat(),
            },
            retry_strategy=RETRY,
            headers={"trace_id": f"{random.getrandbits(64):016x}", "source": "demo"},
        )
        # 85% of orders get packed after a while; the rest wait forever.
        if random.random() < 0.85:
            pending_shipments.append((now + random.uniform(3, 25), oid))

        due = [s for s in pending_shipments if s[0] <= now]
        pending_shipments = [s for s in pending_shipments if s[0] > now]
        for _, packed in due:
            app.emit_event(
                f"shipment.packed:{packed}",
                {"tracking": f"1Z{random.getrandbits(40):010X}", "carrier": random.choice(["dhl", "ups", "post"])},
                queue_name="orders",
            )

        if now >= next_report:
            app.spawn("build-report", {"name": f"daily-{datetime.now():%H%M%S}", "cooldown": 15})
            next_report = now + 20
        if now >= next_sync:
            app.spawn("sync-inventory", {"supplier": random.choice(["acme", "globex", "initech"])}, retry_strategy=RETRY)
            next_sync = now + 8
        if now >= next_reindex:
            app.spawn("reindex", {"index": random.choice(["products", "customers"])}, queue="stalled")
            next_reindex = now + 30

        stop.wait(1 / rate)


def worker(db: str, queue: str, number: int) -> None:
    app = make_app(db, queue)
    worker_id = f"demo-{queue}-{number}"
    while not stop.is_set():
        # One task per round, so that Ctrl-C stops the worker promptly.
        before = time.monotonic()
        app.work_batch(worker_id=worker_id, claim_timeout=60, batch_size=1)
        if time.monotonic() - before < 0.05:
            stop.wait(0.25)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=os.environ.get("ABSURD_DATABASE_URL", "postgresql://localhost/absurd"))
    parser.add_argument("--rate", type=float, default=1.0, help="orders spawned per second (default 1)")
    parser.add_argument("--reset", action="store_true", help="drop and recreate the demo queues first")
    args = parser.parse_args()

    admin = Absurd(args.db)
    existing = set(admin.list_queues())
    for queue in QUEUES:
        if args.reset and queue in existing:
            admin.drop_queue(queue)
            existing.discard(queue)
        if queue not in existing:
            admin.create_queue(queue)
    log(f"queues ready: {', '.join(QUEUES)} on {args.db}")

    threads = [threading.Thread(target=producer, args=(args.db, args.rate), name="producer", daemon=True)]
    for queue, count in [("orders", 3), ("emails", 2), ("reports", 1)]:
        for n in range(1, count + 1):
            threads.append(threading.Thread(target=worker, args=(args.db, queue, n), name=f"{queue}-{n}", daemon=True))
    for t in threads:
        t.start()
    log(f"producing ~{args.rate:g} orders/s with {len(threads) - 1} workers; Ctrl-C to stop")

    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    counter = admin._conn.cursor()  # noqa: SLF001
    while not stop.wait(10):
        counter.execute(
            "SELECT state, count(*) FROM absurd.t_orders GROUP BY state ORDER BY state"
        )
        log("orders: " + ", ".join(f"{state} {n}" for state, n in counter.fetchall()))
    log("stopping")
    sys.exit(0)


if __name__ == "__main__":
    main()
