"""Kafka-style partitioned pub/sub message broker with bounded retention and offset tracking."""

import hashlib
import queue
import threading
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional


@dataclass
class StreamRecord:
    """Immutable message envelope stored in a topic partition."""

    topic: str
    partition: int
    offset: int
    key: str
    value: Dict[str, Any]
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    timestamp: float = field(default_factory=time.time)


SubscriberFn = Callable[[StreamRecord], None]


class StreamBroker:
    """Thread-safe partitioned message broker supporting asynchronous subscribers."""

    def __init__(self, num_partitions: int = 3, max_retention: int = 2000) -> None:
        self.num_partitions = num_partitions
        self.max_retention = max_retention
        self._lock = threading.RLock()
        self._partitions: Dict[str, List[Deque[StreamRecord]]] = {}
        self._offsets: Dict[str, List[int]] = {}
        self._subscribers: Dict[str, List[SubscriberFn]] = defaultdict(list)
        self._queue: queue.Queue[Optional[StreamRecord]] = queue.Queue(maxsize=10000)
        self._running = False
        self._worker: Optional[threading.Thread] = None
        self.total_published = 0
        self.total_delivered = 0

    def ensure_topic(self, topic: str) -> None:
        with self._lock:
            if topic not in self._partitions:
                self._partitions[topic] = [
                    deque(maxlen=self.max_retention) for _ in range(self.num_partitions)
                ]
                self._offsets[topic] = [0 for _ in range(self.num_partitions)]

    def _partition_for_key(self, key: str) -> int:
        if not key:
            return 0
        digest = hashlib.md5(key.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.num_partitions

    def subscribe(self, topic: str, handler: SubscriberFn) -> None:
        self.ensure_topic(topic)
        with self._lock:
            self._subscribers[topic].append(handler)

    def publish(self, topic: str, key: str, value: Dict[str, Any]) -> StreamRecord:
        self.ensure_topic(topic)
        part = self._partition_for_key(key)
        with self._lock:
            offset = self._offsets[topic][part]
            self._offsets[topic][part] += 1
            rec = StreamRecord(
                topic=topic,
                partition=part,
                offset=offset,
                key=key,
                value=value,
            )
            self._partitions[topic][part].append(rec)
            self.total_published += 1

        if self._running:
            try:
                self._queue.put_nowait(rec)
            except queue.Full:
                # Drop oldest buffered dispatch if consumer falls severely behind
                try:
                    self._queue.get_nowait()
                except queue.Empty:
                    pass
                self._queue.put_nowait(rec)
        else:
            self._dispatch(rec)
        return rec

    def _dispatch(self, rec: StreamRecord) -> None:
        with self._lock:
            handlers = list(self._subscribers.get(rec.topic, []))
        for fn in handlers:
            try:
                fn(rec)
                self.total_delivered += 1
            except Exception:
                # Isolate bad subscriber callbacks from stopping pipeline delivery
                pass

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._worker = threading.Thread(target=self._run_dispatcher, daemon=True)
        self._worker.start()

    def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        self._queue.put(None)
        if self._worker:
            self._worker.join(timeout=3)
            self._worker = None

    def _run_dispatcher(self) -> None:
        while self._running:
            rec = self._queue.get()
            if rec is None:
                break
            self._dispatch(rec)

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            topics_info = {
                t: {
                    "partitions": self.num_partitions,
                    "offsets": list(self._offsets[t]),
                    "total_events": sum(self._offsets[t]),
                }
                for t in self._partitions
            }
            return {
                "total_published": self.total_published,
                "total_delivered": self.total_delivered,
                "queue_depth": self._queue.qsize(),
                "topics": topics_info,
            }
