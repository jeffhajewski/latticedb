"""Reactive changefeed worker with durable consumer offsets and loop prevention."""

from __future__ import annotations

import threading
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from latticedb._bindings import LatticeChangesTrimmedError
from latticedb.database import Database
from latticedb.transaction import Transaction
from latticedb.types import StreamRecord

CHANGES_STREAM = "__lattice_changes"

ChangefeedHandler = Callable[[List[StreamRecord], Transaction], None]


class ChangefeedWorker:
    """Durable, batch-atomic reactive worker over LatticeDB's built-in changefeed.

    Reads batches from ``__lattice_changes`` starting at the durable consumer
    offset stored for ``consumer``, filters matching graph mutations, invokes
    ``handler(events, txn)`` inside a write transaction, and commits the
    handler's graph/vector enrichments together with the updated consumer
    offset in one atomic write transaction.
    """

    def __init__(
        self,
        db: Database,
        consumer: str,
        handler: ChangefeedHandler,
        *,
        batch_size: int = 100,
        poll_timeout_ms: int = 250,
        start_after_sequence: int = 0,
        kinds: Optional[Iterable[str]] = None,
        labels: Optional[Iterable[str]] = None,
        edge_types: Optional[Iterable[str]] = None,
        properties: Optional[Iterable[str]] = None,
        ignore_properties: Optional[Iterable[str]] = None,
        on_trimmed: str = "error",
        on_error: Optional[Callable[[Exception], None]] = None,
    ) -> None:
        if not consumer:
            raise ValueError("consumer must be a non-empty string")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if poll_timeout_ms < 0:
            raise ValueError("poll_timeout_ms must be non-negative")
        if start_after_sequence < 0:
            raise ValueError("start_after_sequence must be non-negative")
        if on_trimmed not in ("error", "reset"):
            raise ValueError(f"on_trimmed must be 'error' or 'reset', not {on_trimmed!r}")

        self._db = db
        self._consumer = consumer
        self._handler = handler
        self._batch_size = batch_size
        self._poll_timeout_ms = poll_timeout_ms
        self._start_after_sequence = start_after_sequence
        self._kinds: Optional[Set[str]] = set(kinds) if kinds is not None else None
        self._labels: Optional[Set[str]] = set(labels) if labels is not None else None
        self._edge_types: Optional[Set[str]] = (
            set(edge_types) if edge_types is not None else None
        )
        self._properties: Optional[Set[str]] = (
            set(properties) if properties is not None else None
        )
        self._ignore_properties: Optional[Set[str]] = (
            set(ignore_properties) if ignore_properties is not None else None
        )
        self._on_trimmed = on_trimmed
        self._on_error = on_error

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_error: Optional[Exception] = None

    @property
    def consumer(self) -> str:
        """Consumer identifier used to persist offsets on ``__lattice_changes``."""
        return self._consumer

    @property
    def is_running(self) -> bool:
        """Return True while the background worker thread is active."""
        thread = self._thread
        return thread is not None and thread.is_alive()

    @property
    def last_error(self) -> Optional[Exception]:
        """Most recent exception raised in the background poll loop, if any."""
        return self._last_error

    def current_offset(self) -> int:
        """Return the durable offset for ``consumer``, or ``start_after_sequence``."""
        saved = self._db.get_stream_offset(CHANGES_STREAM, self._consumer)
        return saved if saved is not None else self._start_after_sequence

    def step(self, *, timeout_ms: int = 0) -> int:
        """Poll and atomically process at most one batch of changefeed events.

        Returns the number of filtered events delivered to ``handler``.
        """
        _, matched_count = self._step_batch(timeout_ms=timeout_ms)
        return matched_count

    def drain(self, *, max_batches: Optional[int] = None) -> int:
        """Process all currently available changefeed batches without waiting.

        Returns total number of filtered events delivered to ``handler``.
        """
        if max_batches is not None and max_batches <= 0:
            raise ValueError("max_batches must be positive when set")

        total_matched = 0
        batches = 0
        while True:
            if max_batches is not None and batches >= max_batches:
                break
            raw_count, matched_count = self._step_batch(timeout_ms=0)
            total_matched += matched_count
            batches += 1
            if raw_count == 0:
                break
        return total_matched

    def start(self) -> None:
        """Start processing changefeed batches continuously on a background thread."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._last_error = None
            thread = threading.Thread(
                target=self._run_loop,
                name=f"lattice-changefeed-{self._consumer}",
                daemon=True,
            )
            self._thread = thread
            thread.start()

    def stop(self, *, timeout: Optional[float] = 5.0) -> None:
        """Signal the background worker thread to stop and wait for it to exit."""
        self._stop_event.set()
        with self._lock:
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        with self._lock:
            if self._thread is thread and (thread is None or not thread.is_alive()):
                self._thread = None

    def __enter__(self) -> "ChangefeedWorker":
        self.start()
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.stop()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._step_batch(timeout_ms=self._poll_timeout_ms)
            except Exception as exc:
                self._last_error = exc
                if self._on_error is not None:
                    self._on_error(exc)
                else:
                    self._stop_event.set()
                    break

    def _step_batch(self, *, timeout_ms: int) -> Tuple[int, int]:
        after_seq = self.current_offset()
        reset_applied = False
        try:
            batch = self._db.changes(
                after_sequence=after_seq,
                limit=self._batch_size,
                timeout_ms=timeout_ms,
            )
        except LatticeChangesTrimmedError:
            if self._on_trimmed != "reset":
                raise
            reset_applied = True
            batch = self._db.changes(
                after_sequence=0,
                limit=self._batch_size,
                timeout_ms=timeout_ms,
            )

        if not batch:
            if reset_applied:
                with self._db.write() as txn:
                    txn.set_stream_offset(CHANGES_STREAM, self._consumer, 0)
                    txn.commit()
            return (0, 0)

        last_seq = batch[-1].sequence
        with self._db.write() as txn:
            matched = self._filter_batch(batch, txn)
            if matched:
                self._handler(matched, txn)
            if txn.is_active:
                txn.set_stream_offset(CHANGES_STREAM, self._consumer, last_seq)
                txn.commit()
        return (len(batch), len(matched))

    def _filter_batch(
        self,
        batch: List[StreamRecord],
        txn: Transaction,
    ) -> List[StreamRecord]:
        node_labels_cache: Dict[int, Set[str]] = {}
        edge_type_cache: Dict[int, str] = {}

        if self._labels is not None:
            for rec in batch:
                if isinstance(rec.payload, dict) and rec.kind == "node.label_add":
                    nid = rec.payload.get("node_id")
                    lbl = rec.payload.get("label")
                    if isinstance(nid, int) and isinstance(lbl, str):
                        node_labels_cache.setdefault(nid, set()).add(lbl)

        if self._edge_types is not None:
            for rec in batch:
                if isinstance(rec.payload, dict):
                    eid = rec.payload.get("edge_id")
                    etype = rec.payload.get("type")
                    if isinstance(eid, int) and isinstance(etype, str):
                        edge_type_cache[eid] = etype

        matched: List[StreamRecord] = []
        for rec in batch:
            if self._matches_record(rec, txn, node_labels_cache, edge_type_cache):
                matched.append(rec)
        return matched

    def _matches_record(
        self,
        rec: StreamRecord,
        txn: Transaction,
        node_labels_cache: Dict[int, Set[str]],
        edge_type_cache: Dict[int, str],
    ) -> bool:
        if self._kinds is not None and rec.kind not in self._kinds:
            return False

        payload = rec.payload if isinstance(rec.payload, dict) else {}
        prop_key = payload.get("key")

        if (
            self._ignore_properties is not None
            and isinstance(prop_key, str)
            and prop_key in self._ignore_properties
        ):
            return False

        if self._properties is not None:
            if not isinstance(prop_key, str) or prop_key not in self._properties:
                return False

        has_labels = self._labels is not None
        has_edge_types = self._edge_types is not None
        if not has_labels and not has_edge_types:
            return True

        entity = payload.get("entity")
        if not isinstance(entity, str):
            if rec.kind.startswith("edge."):
                entity = "edge"
            elif rec.kind.startswith("node."):
                entity = "node"

        if entity == "node":
            if self._labels is None:
                return False
            ev_label = payload.get("label")
            if isinstance(ev_label, str) and ev_label in self._labels:
                return True
            node_id = payload.get("node_id")
            if isinstance(node_id, int):
                labels = self._resolve_node_labels(node_id, txn, node_labels_cache)
                return any(lbl in self._labels for lbl in labels)
            return False

        if entity == "edge":
            if self._edge_types is None:
                return False
            ev_type = payload.get("type")
            if isinstance(ev_type, str):
                return ev_type in self._edge_types
            edge_id = payload.get("edge_id")
            if isinstance(edge_id, int) and edge_id in edge_type_cache:
                return edge_type_cache[edge_id] in self._edge_types
            return False

        return False

    @staticmethod
    def _resolve_node_labels(
        node_id: int,
        txn: Transaction,
        cache: Dict[int, Set[str]],
    ) -> Set[str]:
        existing = cache.get(node_id, set())
        node = txn.get_node(node_id)
        if node is not None:
            merged = set(existing)
            merged.update(node.labels)
            cache[node_id] = merged
            return merged
        cache[node_id] = existing
        return existing
