"""Replays SIMULATED shopping events built from real Silver rows. Not a real clickstream."""
import asyncio
import json
import os
import random
from datetime import datetime, timedelta, timezone

import pandas as pd

SEED = 42
RATE = 10          # events per second (the brief allows 5 to 20)
EVENT_TYPES = ["view", "cart", "purchase"]


def build_event(row, n, start, rng):
    """Turn one Silver row into one event. n = event number, start = replay start (UTC)."""
    return {
        "event_id": f"evt-{SEED}-{n:07d}",
        "product_id": str(row["product_id"]),
        "category": str(row["category"]),
        "event_type": rng.choice(EVENT_TYPES),
        "metric_value": (float(row["secondary_metric"]) - 3) / 2,   # satisfaction 1..5 becomes -1..1
        "latency_ms": rng.randint(20, 800),                         # simulated page-response time
        "event_timestamp": (start + timedelta(seconds=n / RATE)).isoformat(),
    }


async def send_with_retry(producer, batch, tries=3):
    """Send a batch. If it fails, wait 1 then 2 seconds and try again. Return True or False."""
    for attempt in range(tries):
        try:
            await producer.send_batch(batch)
            return True
        except Exception as error:   # network or service error: log it, never hide it
            print(f"SEND FAILED try {attempt + 1}/{tries}: {type(error).__name__}", flush=True)
            if attempt < tries - 1:
                await asyncio.sleep(2 ** attempt)
    return False


async def run():
    from azure.eventhub import EventData
    from azure.eventhub.aio import EventHubProducerClient

    rows = pd.read_parquet("exports/silver.parquet").to_dict("records")
    rng = random.Random(SEED)
    rng.shuffle(rows)
    start = datetime.now(timezone.utc)
    print(f"REPLAY START {start.isoformat()} | SIMULATED | seed={SEED} | rate={RATE}/s", flush=True)
    producer = EventHubProducerClient.from_connection_string(os.environ["EH_CONN_STR"])
    clock = asyncio.get_running_loop()
    began = clock.time()
    sent = failed = n = 0
    try:
        async with producer:
            while True:
                batch = await producer.create_batch()
                for _ in range(RATE):
                    data = EventData(json.dumps(build_event(rows[n % len(rows)], n, start, rng)))
                    data.properties = {"origin": "simulated"}   # label outside the seven fields
                    batch.add(data)
                    n += 1
                if await send_with_retry(producer, batch):
                    sent += RATE
                else:
                    failed += RATE
                print(f"sent={sent} failed={failed}", flush=True)
                # wait until the next whole second of the replay, so the rate stays at RATE
                await asyncio.sleep(max(0, began + n / RATE - clock.time()))
    except asyncio.CancelledError:
        print("Stopping cleanly...", flush=True)
    finally:
        print(f"TOTAL sent={sent} failed={failed}", flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
