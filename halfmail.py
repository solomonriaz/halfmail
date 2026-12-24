"""A message queue in one file, with messages that wait for your database.

A service often has to do two things together: save an order, and tell others about it. If it
crashes between the two, either an order goes unannounced or an announcement has no order.

With a half message the queue is told first, but keeps the message to itself. Then the service
saves the order and confirms. If the confirmation never comes, the queue asks. This is how
transactional messages work in RocketMQ.
"""

from __future__ import annotations

import copy
import heapq
import json
import os
import struct
import time
import zlib
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

_HEAD = struct.Struct("<II")  # length and crc of the record that follows


class Message(NamedTuple):
    topic: str
    offset: int  # position in the topic, from 0
    body: Any
    id: int  # the same if a message is delivered twice


class Broker:
    """Everything that happens is one record at the end of the log, and the state is what you get
    from reading the log from the start. Bodies are anything JSON can hold.

    One process at a time. Messages are delivered at least once, in order, until acknowledged.
    """

    def __init__(self, path: str | Path, clock: Callable[[], float] = time.time) -> None:
        self.clock = clock
        self._topics: dict[str, list[Message]] = {}
        self._half: dict[int, dict[str, Any]] = {}  # waiting for commit or rollback
        self._later: list[tuple[float, int, str, Any]] = []  # delayed messages, soonest first
        self._acked: dict[tuple[str, str], int] = {}  # (topic, group) -> next offset
        self._next = 1
        self._file = open(path, "a+b")  # noqa: SIM115  closed in close()
        self._file.seek(0)
        data, end = self._file.read(), 0
        while end + _HEAD.size <= len(data):
            length, crc = _HEAD.unpack_from(data, end)
            record = data[end + _HEAD.size : end + _HEAD.size + length]
            if len(record) < length or zlib.crc32(record) != crc:
                break
            self._apply(json.loads(record))
            end += _HEAD.size + length
        self._file.truncate(end)  # the rest is a record that a crash cut off
        if os.name != "nt":  # a new file can vanish in a power cut until its folder is synced too
            folder = os.open(Path(path).parent, os.O_RDONLY)
            try:
                os.fsync(folder)
            finally:
                os.close(folder)

    def close(self) -> None:
        self._file.close()

    # Producers

    def send(self, topic: str, body: Any, delay: float = 0) -> int:
        """Returns once the message is on disk."""
        at = self.clock() + delay if delay else 0
        return self._log(do="send", id=self._next, topic=topic, body=body, at=at)

    def prepare(self, topic: str, body: Any) -> int:
        """Stores a message that nobody can see yet."""
        return self._log(do="half", id=self._next, topic=topic, body=body, at=self.clock())

    def commit(self, id_: int) -> None:
        """Shows a half message to consumers. Doing it twice is fine, changing your mind is not."""
        self._end(id_, "commit")

    def rollback(self, id_: int) -> None:
        self._end(id_, "rollback")

    def check_back(self, ask: Callable[[str, Any], bool | None], older_than: float = 60) -> int:
        """Asks about half messages that were left alone: did the transaction for this one go
        through? True shows it, False drops it, None means not known yet. Returns how many were
        settled."""
        settled = 0
        for id_, half in list(self._half.items()):
            if self.clock() - half["at"] >= older_than:
                answer = ask(half["topic"], half["body"])
                if answer is not None:
                    self._end(id_, "commit" if answer else "rollback")
                    settled += 1
        return settled

    def _end(self, id_: int, how: str) -> None:
        if id_ in self._half:
            self._log(do=how, id=id_)
        elif not 0 < id_ < self._next:
            raise KeyError(f"no message {id_}")

    # Consumers

    def fetch(self, topic: str, group: str, limit: int = 100) -> list[Message]:
        """The next messages for a group. The same ones come again until they are acknowledged."""
        while self._later and self._later[0][0] <= self.clock():
            self._log(do="due", id=self._later[0][1])
        start = self._acked.get((topic, group), 0)
        # Copies, so that a consumer who changes a body does not change it for the others.
        return copy.deepcopy(self._topics.get(topic, [])[start : start + limit])

    def ack(self, message: Message, group: str) -> None:
        """This message and all before it are done."""
        if message.offset + 1 > self._acked.get((message.topic, group), 0):
            self._log(do="ack", topic=message.topic, group=group, next=message.offset + 1)

    # The log

    def _log(self, **record: Any) -> int:
        data = json.dumps(record, separators=(",", ":")).encode()
        self._file.write(_HEAD.pack(len(data), zlib.crc32(data)) + data)
        self._file.flush()
        os.fsync(self._file.fileno())
        self._apply(json.loads(data))  # only what is on disk has happened, exactly as it is there
        return record.get("id", 0)

    def _apply(self, r: dict[str, Any]) -> None:
        if r["do"] in ("send", "half"):
            self._next = r["id"] + 1
        if r["do"] == "half":
            self._half[r["id"]] = r
        elif r["do"] == "send" and r["at"]:
            heapq.heappush(self._later, (r["at"], r["id"], r["topic"], r["body"]))
        elif r["do"] == "send":
            self._show(r["topic"], r["body"], r["id"])
        elif r["do"] == "due":
            _, id_, topic, body = heapq.heappop(self._later)
            self._show(topic, body, id_)
        elif r["do"] == "ack":
            self._acked[r["topic"], r["group"]] = r["next"]
        else:
            half = self._half.pop(r["id"])
            if r["do"] == "commit":
                self._show(half["topic"], half["body"], r["id"])

    def _show(self, topic: str, body: Any, id_: int) -> None:
        messages = self._topics.setdefault(topic, [])
        messages.append(Message(topic, len(messages), body, id_))
