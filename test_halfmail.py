import json
import os
import random
import stat

import pytest

from halfmail import Broker
from shop import demo


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def path(tmp_path):
    return tmp_path / "queue"


def bodies(broker, topic="t", group="g"):
    return [m.body for m in broker.fetch(topic, group)]


def test_messages_come_again_until_acknowledged(path):
    broker = Broker(path)
    for i in range(5):
        broker.send("t", {"n": i})
    first = broker.fetch("t", "a", limit=3)
    assert [m.body["n"] for m in first] == [0, 1, 2] and broker.fetch("t", "a", limit=3) == first
    broker.ack(first[1], "a")
    assert [m.body["n"] for m in broker.fetch("t", "a")] == [2, 3, 4]
    broker.ack(first[0], "a")  # late, and must not move the group back
    assert len(broker.fetch("t", "a")) == 3 and len(broker.fetch("t", "b")) == 5
    broker.close()
    assert len(Broker(path).fetch("t", "a")) == 3


def test_a_half_message_is_invisible_until_committed(path):
    broker = Broker(path)
    a, b = broker.prepare("t", "a"), broker.prepare("t", "b")
    assert bodies(broker) == []
    broker.commit(b)
    broker.rollback(a)
    broker.commit(a)  # too late, and harmless
    broker.commit(b)
    assert bodies(broker) == ["b"]
    with pytest.raises(KeyError):
        broker.commit(99)


def test_check_back(path, clock):
    broker = Broker(path, clock)
    for body in ("yes", "no", "wait"):
        broker.prepare("t", body)
    answers = {"yes": True, "no": False, "wait": None}
    assert broker.check_back(lambda topic, body: answers[body]) == 0  # still young
    clock.now += 60
    broker.close()
    broker = Broker(path, clock)  # the age survives a restart
    assert broker.check_back(lambda topic, body: answers[body]) == 2
    assert bodies(broker) == ["yes"]


def test_delayed_messages(path, clock):
    broker = Broker(path, clock)
    broker.send("t", "late", delay=20)
    broker.send("t", "soon", delay=10)
    broker.send("t", "now")
    assert bodies(broker) == ["now"]
    clock.now += 10
    assert bodies(broker) == ["now", "soon"]
    broker.close()
    broker = Broker(path, clock)
    clock.now += 10
    assert bodies(broker) == ["now", "soon", "late"]


def state(broker):
    return json.dumps([broker._topics, broker._half, sorted(broker._later), sorted(broker._acked.items()), broker._next])  # fmt: skip


@pytest.mark.parametrize("seed", range(8))
def test_a_log_cut_at_any_byte_gives_back_an_earlier_state(path, clock, seed, monkeypatch):
    rng, broker, halves = random.Random(seed), Broker(path, clock), []
    states = {0: state(broker)}  # by the length of the log
    write = broker._log

    def log(**record):
        id_ = write(**record)
        states[path.stat().st_size] = state(broker)
        return id_

    monkeypatch.setattr(broker, "_log", log)
    for i in range(30):
        clock.now += rng.random()
        action = rng.choice(["send", "delay", "half", "end", "ack", "fetch"])
        if action == "send":
            broker.send("t", i)
        elif action == "delay":
            broker.send("t", i, delay=rng.random() * 5)
        elif action == "half":
            halves.append(broker.prepare("t", "é" * i))
        elif action == "end" and halves:
            rng.choice([broker.commit, broker.rollback])(halves.pop(rng.randrange(len(halves))))
        elif (messages := broker.fetch("t", "g", limit=3)) and action == "ack":
            broker.ack(messages[-1], "g")
    broker.close()
    data = path.read_bytes()
    for cut in range(len(data) + 1):
        path.write_bytes(data[:cut])
        broker = Broker(path, clock)
        assert state(broker) == states[max(end for end in states if end <= cut)]
        broker.send("t", "after")  # and the queue still works
        broker.close()
        reopened = Broker(path, clock)
        assert state(reopened) == state(broker)
        reopened.close()


def test_orders_and_announcements_agree_whatever_crashes(tmp_path):
    for seed in range(10):
        folder = tmp_path / str(seed)
        folder.mkdir()
        result = demo(folder, "half message", orders=100, crash=0.2, seed=seed)
        assert result["crashes"] > 10
        assert result["saved_but_never_announced"] == result["announced_but_never_saved"] == 0
        assert result["announced_twice"] == 0


def test_the_simple_ways_do_not_agree(tmp_path):
    for name, way in (("a", "save, then send"), ("b", "send, then save")):
        (tmp_path / name).mkdir()
        result = demo(tmp_path / name, way)
        assert result["saved_but_never_announced"] + result["announced_but_never_saved"] > 0


def test_a_body_is_what_the_disk_has_whoever_changes_it_later(path, clock):
    broker, order = Broker(path, clock), {"id": 17, "items": ("a", "b")}
    broker.send("t", order)
    half = broker.prepare("t", order)
    order["id"] = 99
    broker.commit(half)
    broker.fetch("t", "g")[0].body["id"] = 98
    expected = [{"id": 17, "items": ["a", "b"]}] * 2
    assert bodies(broker) == expected
    broker.close()
    broker = Broker(path, clock)
    assert bodies(broker) == expected
    broker.close()


@pytest.mark.skipif(os.name == "nt", reason="Windows cannot sync folders")
def test_a_new_queue_is_synced_together_with_its_folder(path, clock, monkeypatch):
    synced, real = [], os.fsync

    def fsync(handle):
        synced.append(stat.S_ISDIR(os.fstat(handle).st_mode))
        real(handle)

    monkeypatch.setattr(os, "fsync", fsync)
    Broker(path, clock).close()
    assert synced == [True]
