"""Orders lost and invented by crashes, and speed. Writes results.json."""

import json
import os
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor

from halfmail import Broker
from shop import WAYS, demo


def crashes(way):
    with tempfile.TemporaryDirectory() as folder:
        return demo(folder, way, orders=10_000, crash=0.01)


if __name__ == "__main__":
    with ProcessPoolExecutor() as pool:
        ways = dict(zip(WAYS, pool.map(crashes, WAYS)))
    with tempfile.TemporaryDirectory() as folder:
        broker, body = Broker(os.path.join(folder, "queue")), "x" * 200
        n = 5000
        begin = time.perf_counter()
        for _ in range(n):
            broker.send("t", body)
        sent = time.perf_counter() - begin
        begin = time.perf_counter()
        for _ in range(n):
            broker.commit(broker.prepare("t", body))
        halves = time.perf_counter() - begin
        broker.close()
        begin = time.perf_counter()
        Broker(os.path.join(folder, "queue")).close()
        opened = time.perf_counter() - begin
    results = {
        "orders": 10_000,
        "ways": ways,
        "sends_per_s": round(n / sent),
        "half_messages_per_s": round(n / halves),
        "records_reopened_per_s": round(3 * n / opened),
    }
    print(json.dumps(results, indent=2))
    with open("results.json", "w") as file:
        json.dump(results, file, indent=2)
