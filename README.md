# halfmail

[![tests](https://github.com/solomonriaz/halfmail/actions/workflows/tests.yml/badge.svg)](https://github.com/solomonriaz/halfmail/actions/workflows/tests.yml)

A shop saves an order in its database and then tells other services about it. If it crashes between the two, the order exists and nobody hears of it. In a test with 10,000 orders and 190 crashes, that happened 88 times. With the half messages in this queue it happened 0 times in 287 crashes.

```python
from halfmail import Broker

queue = Broker("queue.log")
half = queue.prepare("orders", {"id": 17})  # stored, and invisible
if save_order(17):
    queue.commit(half)  # now consumers can see it
else:
    queue.rollback(half)

# If the program died before commit or rollback, the queue asks later:
queue.check_back(lambda topic, order: order_exists(order["id"]))
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/results-dark.svg">
  <img src="assets/results-light.svg" alt="Half messages leave no order and announcement out of step. save, then send 88; send, then save 1,148; half message 0">
</picture>

## Inspired by Alibaba Cloud

[RocketMQ](https://github.com/apache/rocketmq) was created at Alibaba and is now an Apache project. Its [transactional messages](https://rocketmq.apache.org/docs/featureBehavior/04transactionmessage) solve this problem with half messages and a check-back. I liked how simple the idea is and wanted to see whether it really covers every crash.

This is an independent project. It is not affiliated with Alibaba or Apache.

## How it works

The whole queue is one file. Everything that happens is one record at the end of it: a message, a commit, an acknowledgement. Opening the file reads the records from the start. A record has a length and a checksum, so one that was cut off by a crash is noticed and removed.

It also has delayed messages, groups of consumers that each keep their own place, and delivery that repeats a message until it is acknowledged.

## Results

From `results.json`, written by `python benchmark.py`. 10,000 orders, one in ten fails for reasons of its own, and the shop has a 1% chance of a crash at every point between two steps.

| Way | Crashes | Saved, never announced | Announced, never saved |
|---|---|---|---|
| Save, then send | 190 | 88 | 0 |
| Send, then save | 198 | 0 | 1,148 |
| Half message | 287 | 0 | 0 |

The half message has more crashes because it has more steps in which to crash. In the second row most of the 1,148 are not crashes. They are the orders that failed after they had been announced.

A test also cuts the file at every byte, for eight random histories. The queue must open with exactly the state it had after the last whole record.

Speed on an Apple laptop: 21,200 messages or 11,300 half messages per second, each one synced on its own. On macOS a sync does not force the drive to empty its cache, so expect less on a server that does.

## Run it

```
git clone https://github.com/solomonriaz/halfmail
cd halfmail
pip install -e ".[dev]"
pytest
python benchmark.py
```

## Limitations

- One process at a time, and no network.
- The file only grows. There is no cleanup of old messages, and all of them are kept in memory.
- A consumer can see a message twice if it crashes before it acknowledges. The `id` of a message lets it notice.
- The check-back is only as good as the answer. If the order is still being saved while the queue asks, the callback has to return `None`.

## License

MIT, for the code in this repository.
