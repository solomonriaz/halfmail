"""A shop that saves orders in SQLite and announces them, in three ways, and crashes a lot."""

import random
import sqlite3
from pathlib import Path

from halfmail import Broker


class Crash(Exception):
    pass


class Shop:
    def __init__(self, folder, way, rng, crash=0.0):
        self.folder, self.way, self.rng, self.crash = Path(folder), way, rng, crash
        self.crashes = 0
        self.open()

    def open(self):
        self.db = sqlite3.connect(self.folder / "orders", isolation_level=None)
        self.db.execute("pragma synchronous=off")  # the test is about order, not about power cuts
        self.db.execute("create table if not exists orders (id integer primary key)")
        self.queue = Broker(self.folder / "queue", clock=lambda: 0)

    def close(self):
        self.db.close()
        self.queue.close()

    def maybe_crash(self):
        if self.rng.random() < self.crash:
            raise Crash

    def save(self, number):
        # Some orders fail for reasons of their own, such as an empty stock.
        if self.rng.random() < 0.1:
            return False
        self.db.execute("insert into orders values (?)", (number,))
        return True

    def order(self, number):
        if self.way == "save, then send":
            saved = self.save(number)
            self.maybe_crash()
            if saved:
                self.queue.send("orders", number)
        elif self.way == "send, then save":
            self.queue.send("orders", number)
            self.maybe_crash()
            self.save(number)
        else:
            half = self.queue.prepare("orders", number)
            self.maybe_crash()
            saved = self.save(number)
            self.maybe_crash()
            (self.queue.commit if saved else self.queue.rollback)(half)
        self.maybe_crash()

    def run(self, orders):
        for number in range(orders):
            try:
                self.order(number)
            except Crash:
                self.crashes += 1
                self.close()
                self.open()
        self.queue.check_back(self.was_saved, older_than=0)
        saved = {n for (n,) in self.db.execute("select id from orders")}
        told = [m.body for m in self.queue.fetch("orders", "check", limit=orders * 2)]
        self.close()
        return {
            "saved": len(saved),
            "saved_but_never_announced": len(saved - set(told)),
            "announced_but_never_saved": len(set(told) - saved),
            "announced_twice": len(told) - len(set(told)),
            "crashes": self.crashes,
        }

    def was_saved(self, topic, number):
        return bool(self.db.execute("select 1 from orders where id = ?", (number,)).fetchone())


WAYS = ("save, then send", "send, then save", "half message")


def demo(folder, way, orders=300, crash=0.05, seed=0):
    return Shop(folder, way, random.Random(seed), crash).run(orders)
