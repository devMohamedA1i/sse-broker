"""In-process Server-Sent Events broker with replay."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from dataclasses import dataclass


def _clean_event_name(name: str) -> str:
    text = str(name)
    if any(ch in text for ch in ("\r", "\n", "\x00")):
        raise ValueError("event name must not contain CR, LF, or NUL")
    return text


@dataclass(frozen=True, slots=True)
class BrokerEvent:
    id: int
    event: str
    data: str
    timestamp: float = 0.0

    def encode(self):
        safe_event = str(self.event).replace("\r", "").replace("\n", "").replace("\x00", "")
        lines = [f"id: {self.id}", f"event: {safe_event}"]
        lines.extend(f"data: {line}" for line in self.data.splitlines() or [""])
        return ("\n".join(lines) + "\n\n").encode()


class Broker:
    def __init__(self, history_size=1000):
        if history_size < 1:
            raise ValueError("history_size must be positive")
        self.history_size = int(history_size)
        self._events = deque(maxlen=self.history_size)
        self._next_id = 1
        self._subscribers = set()
        self._lock = asyncio.Lock()

    async def publish(self, event, data):
        safe_event = _clean_event_name(event)
        async with self._lock:
            item = BrokerEvent(self._next_id, safe_event, str(data), time.time())
            self._next_id += 1
            self._events.append(item)
            for queue in list(self._subscribers):
                if queue.full():
                    with contextlib.suppress(asyncio.QueueEmpty):
                        queue.get_nowait()
                queue.put_nowait(item)
            return item

    def subscribe(self, last_event_id=None):
        queue = asyncio.Queue(maxsize=max(1000, self.history_size))
        replay = []
        if last_event_id is not None:
            try:
                start = int(last_event_id)
            except (TypeError, ValueError) as exc:
                raise ValueError("last_event_id must be an integer") from exc
            replay = [e for e in self._events if e.id > start]
        self._subscribers.add(queue)
        return queue, replay

    def unsubscribe(self, queue):
        self._subscribers.discard(queue)

    @property
    def subscriber_count(self):
        return len(self._subscribers)

    def history(self, after_id=None, limit=None):
        items = list(self._events)
        if after_id is not None:
            items = [e for e in items if e.id > int(after_id)]
        if limit is not None:
            lim = int(limit)
            return [] if lim <= 0 else items[-lim:]
        return items
