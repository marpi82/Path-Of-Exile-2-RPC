"""Regression tests for persistent Discord cleanup obligations."""

from __future__ import annotations

import asyncio
import json
import struct
import threading
import time
import unittest
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

from game_state import GameStateStore
from rpc_worker import RpcWorker
from tests.fakes import sample_character, wait_until


def ipc_frame(payload: dict, opcode: int = 1) -> bytes:
    raw = json.dumps(payload).encode("utf-8")
    return struct.pack("<ii", opcode, len(raw)) + raw


def decode_frames(writes: List[bytes]) -> List[Tuple[int, Dict[str, Any]]]:
    frames = []
    for raw in writes:
        if len(raw) < 8:
            continue
        opcode, length = struct.unpack("<ii", raw[:8])
        payload = json.loads(raw[8 : 8 + length].decode("utf-8"))
        frames.append((opcode, payload))
    return frames


def handshake_count(writes: List[bytes]) -> int:
    return sum(1 for opcode, _payload in decode_frames(writes) if opcode == 0)


def activity_frames(writes: List[bytes]) -> List[Dict[str, Any]]:
    found = []
    for opcode, payload in decode_frames(writes):
        args = payload.get("args") if isinstance(payload, dict) else None
        activity = args.get("activity") if isinstance(args, dict) else None
        if opcode == 1 and isinstance(activity, dict):
            found.append(payload)
    return found


def clear_frames(writes: List[bytes]) -> List[Dict[str, Any]]:
    found = []
    for opcode, payload in decode_frames(writes):
        args = payload.get("args") if isinstance(payload, dict) else None
        if opcode == 1 and isinstance(args, dict) and args.get("activity") is None:
            found.append(payload)
    return found


class MemoryReader:
    def __init__(self) -> None:
        self._chunks: List[bytes] = []
        self._cv = threading.Condition()

    def feed(self, data: bytes) -> None:
        if not data:
            return
        pieces = [data[:5], data[5:]] if len(data) > 5 else [data]
        with self._cv:
            self._chunks.extend(piece for piece in pieces if piece)
            self._cv.notify_all()

    async def read(self, size: int) -> bytes:
        deadline = time.monotonic() + 5.0
        while True:
            with self._cv:
                if self._chunks:
                    chunk = self._chunks.pop(0)
                    if len(chunk) > size:
                        self._chunks.insert(0, chunk[size:])
                        return chunk[:size]
                    return chunk
            if time.monotonic() >= deadline:
                return b""
            await asyncio.sleep(0.001)


class RecordingWriter:
    def __init__(self, reader: MemoryReader, hub: "IpcHub") -> None:
        self.reader = reader
        self.hub = hub

    def write(self, data: bytes) -> None:
        payload = bytes(data)
        self.hub.writes.append(payload)
        self.hub.on_write(payload, self.reader)

    def close(self) -> None:
        self.hub.close_count += 1

    async def wait_closed(self) -> None:
        self.hub.wait_closed_count += 1


class IpcHub:
    def __init__(self) -> None:
        self.writes: List[bytes] = []
        self.close_count = 0
        self.wait_closed_count = 0
        self.connect_count = 0
        self.clear_count = 0
        self.activity_count = 0
        self.reject_clears_until = 0
        self.hold_clear_number: Optional[int] = None
        self.accept_held_clear = False
        self.reject_updates = False
        self.reject_updates_after: Optional[int] = None
        self.held_clear_written = threading.Event()
        self.release_held_clear = threading.Event()
        self.worker: Optional[RpcWorker] = None

    def on_write(self, data: bytes, reader: MemoryReader) -> None:
        if len(data) < 8:
            return
        opcode, length = struct.unpack("<ii", data[:8])
        payload = json.loads(data[8 : 8 + length].decode("utf-8"))
        if opcode == 0:
            reader.feed(ipc_frame({"cmd": "DISPATCH", "evt": "READY", "data": {}}))
            return
        args = payload.get("args") if isinstance(payload, dict) else None
        activity = args.get("activity") if isinstance(args, dict) else "missing"
        is_clear = opcode == 1 and isinstance(args, dict) and activity is None
        is_activity = opcode == 1 and isinstance(activity, dict)
        nonce = payload.get("nonce")
        if is_activity:
            self.activity_count += 1
        if is_clear:
            self.clear_count += 1

        reject = False
        if is_activity and self.reject_updates:
            reject = True
        if (
            is_activity
            and self.reject_updates_after is not None
            and self.activity_count > self.reject_updates_after
        ):
            reject = True
        if is_clear and self.clear_count <= self.reject_clears_until:
            reject = True
        if is_clear and self.hold_clear_number == self.clear_count:
            self.held_clear_written.set()
            if not self.release_held_clear.wait(3.0):
                raise TimeoutError("held clear reply was not released")
            reject = not self.accept_held_clear

        if reject:
            reader.feed(
                ipc_frame(
                    {
                        "cmd": "SET_ACTIVITY",
                        "evt": "ERROR",
                        "data": {"code": 4000, "message": "rejected"},
                        "nonce": nonce,
                    }
                )
            )
        else:
            reader.feed(
                ipc_frame({"cmd": "SET_ACTIVITY", "evt": None, "data": {}, "nonce": nonce})
            )


class R6CorrectionTests(unittest.TestCase):
    def _start_ipc_worker(
        self, hub: IpcHub, store: Optional[GameStateStore] = None
    ) -> Tuple[GameStateStore, threading.Event, RpcWorker]:
        store = store or GameStateStore()
        if not store.snapshot().game_running:
            store.start_session(12345, sample_character())
        stop_event = threading.Event()

        async def fake_open(_path):
            hub.connect_count += 1
            reader = MemoryReader()
            writer = RecordingWriter(reader, hub)
            return reader, writer

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=30.0,
            min_publish_interval=0.0,
        )
        hub.worker = worker
        patches = [
            patch("rpc_worker.find_unix_ipc_path", lambda timeout: "/tmp/r6-fake-ipc"),
            patch("asyncio.open_unix_connection", fake_open),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.addCleanup(hub.release_held_clear.set)
        return store, stop_event, worker

    def _await_first_publication(self, worker: RpcWorker) -> None:
        self.assertTrue(
            wait_until(
                lambda: worker._presence_active and worker._last_published_revision == 1,
                timeout=2.0,
            ),
            "first SET_ACTIVITY was not acknowledged",
        )

    def _obligation(self, worker: RpcWorker) -> Optional[int]:
        return getattr(worker, "_cleanup_obligation", "missing")

    def _stop_after_held_clear(self, worker: RpcWorker, hub: IpcHub) -> bool:
        self.assertTrue(hub.held_clear_written.wait(2.0), "held clear was not written")
        result: Dict[str, Any] = {}

        def do_stop() -> None:
            result["ok"] = worker.stop(timeout=1.0)

        stopper = threading.Thread(target=do_stop, daemon=True)
        stopper.start()
        self.assertTrue(wait_until(worker._stop_requested, timeout=1.0), "stop was not requested")
        hub.release_held_clear.set()
        stopper.join(2.0)
        self.assertIn("ok", result)
        worker._thread.join(2.0)
        self.assertFalse(worker._thread.is_alive())
        return bool(result["ok"])

    def test_rejected_retry_during_stop_reports_incomplete(self) -> None:
        hub = IpcHub()
        hub.reject_clears_until = 1
        hub.hold_clear_number = 2
        hub.accept_held_clear = False
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        self.assertIsNotNone(self._obligation(worker))
        store.end_session()
        stopped = self._stop_after_held_clear(worker, hub)
        self.assertFalse(stopped)
        self.assertTrue(worker._shutdown_incomplete)
        self.assertIsNotNone(self._obligation(worker))
        self.assertEqual(worker._last_published_revision, -1)
        self.assertEqual(handshake_count(hub.writes), 2)
        self.assertEqual(len(activity_frames(hub.writes)), 1)
        self.assertEqual(len(clear_frames(hub.writes)), 2)
        self.assertEqual(hub.connect_count, 2)
        self.assertEqual(hub.close_count, 2)
        self.assertFalse(worker.stop(timeout=1.0))

    def test_accepted_retry_during_stop_reports_success(self) -> None:
        hub = IpcHub()
        hub.reject_clears_until = 1
        hub.hold_clear_number = 2
        hub.accept_held_clear = True
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        store.end_session()
        stopped = self._stop_after_held_clear(worker, hub)
        self.assertTrue(stopped)
        self.assertFalse(worker._shutdown_incomplete)
        self.assertIsNone(self._obligation(worker))
        self.assertEqual(worker._last_published_revision, 2)
        self.assertEqual(len(clear_frames(hub.writes)), 2)

    def test_obligation_survives_failed_clear_and_reconnect(self) -> None:
        hub = IpcHub()
        hub.reject_clears_until = 1
        hub.hold_clear_number = 2
        hub.accept_held_clear = True
        store, stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        created = self._obligation(worker)
        self.assertIsNotNone(created)
        store.end_session()
        self.assertTrue(hub.held_clear_written.wait(2.0))
        self.assertEqual(self._obligation(worker), created)
        self.assertFalse(worker._presence_active)
        self.assertGreaterEqual(hub.connect_count, 2)
        hub.release_held_clear.set()
        self.assertTrue(
            wait_until(lambda: self._obligation(worker) is None, timeout=2.0),
            "accepted retry did not retire the obligation",
        )
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

    def test_transition_table(self) -> None:
        cases = [
            {
                "name": "clear failure during shutdown",
                "setup": "overlap_reject",
                "stop": False,
                "obligation": True,
            },
            {
                "name": "successful ordinary shutdown",
                "setup": "ordinary_success",
                "stop": True,
                "obligation": False,
            },
            {
                "name": "no previously published activity",
                "setup": "no_publish",
                "stop": True,
                "obligation": False,
            },
            {
                "name": "successful retry before shutdown then new publication",
                "setup": "next_session",
                "stop": True,
                "obligation": False,
            },
            {
                "name": "deadline expiry before retry",
                "setup": "expiry_before_retry",
                "stop": False,
                "obligation": True,
            },
            {
                "name": "rejected republish after failed update",
                "setup": "rejected_republish",
                "stop": False,
                "obligation": True,
            },
            {
                "name": "multiple disconnects then rejected retry during stop",
                "setup": "multi_disconnect",
                "stop": False,
                "obligation": True,
            },
        ]
        for case in cases:
            with self.subTest(case["name"]):
                self._run_transition_case(case)

    def _run_transition_case(self, case: Dict[str, Any]) -> None:
        setup = case["setup"]
        if setup == "overlap_reject":
            hub = IpcHub()
            hub.hold_clear_number = 1
            hub.accept_held_clear = False
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            store.end_session()
            stopped = self._stop_after_held_clear(worker, hub)
        elif setup == "ordinary_success":
            hub = IpcHub()
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            stopped = worker.stop(timeout=1.0)
        elif setup == "no_publish":
            hub = IpcHub()
            hub.reject_updates = True
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self.assertTrue(wait_until(lambda: hub.activity_count >= 1, timeout=2.0))
            stopped = worker.stop(timeout=1.0)
        elif setup == "next_session":
            hub = IpcHub()
            hub.reject_clears_until = 1
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            first = self._obligation(worker)
            store.end_session()
            self.assertTrue(
                wait_until(
                    lambda: worker._last_published_revision == 2
                    and self._obligation(worker) is None,
                    timeout=2.0,
                )
            )
            store.start_session(9876, sample_character())
            self.assertTrue(
                wait_until(
                    lambda: worker._presence_active
                    and worker._last_published_revision == 3
                    and self._obligation(worker) not in (None, first),
                    timeout=2.0,
                )
            )
            store.end_session()
            self.assertTrue(
                wait_until(
                    lambda: worker._last_published_revision == 4
                    and self._obligation(worker) is None,
                    timeout=2.0,
                )
            )
            stopped = worker.stop(timeout=1.0)
            self.assertEqual(worker._last_published_revision, 4)
        elif setup == "expiry_before_retry":
            hub = IpcHub()
            hub.reject_clears_until = 99
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            store.end_session()
            self.assertTrue(wait_until(lambda: hub.clear_count >= 1, timeout=2.0))
            self.assertTrue(wait_until(lambda: hub.connect_count >= 2, timeout=2.0))
            stopped = worker.stop(timeout=0.0)
        elif setup == "rejected_republish":
            hub = IpcHub()
            hub.reject_updates_after = 1
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            store.update_character(sample_character(level="43"))
            self.assertTrue(
                wait_until(lambda: hub.connect_count >= 2 and hub.activity_count >= 3, timeout=2.0)
            )
            stopped = worker.stop(timeout=1.0)
            self.assertEqual(len(clear_frames(hub.writes)), 0)
        elif setup == "multi_disconnect":
            hub = IpcHub()
            hub.reject_clears_until = 2
            hub.hold_clear_number = 3
            hub.accept_held_clear = False
            store, _stop_event, worker = self._start_ipc_worker(hub)
            worker.start()
            self._await_first_publication(worker)
            created = self._obligation(worker)
            store.end_session()
            self.assertTrue(hub.held_clear_written.wait(2.0))
            self.assertEqual(self._obligation(worker), created)
            self.assertGreaterEqual(hub.connect_count, 3)
            stopped = self._stop_after_held_clear(worker, hub)
            self.assertEqual(len(clear_frames(hub.writes)), 3)
        else:
            self.fail(f"unknown setup {setup}")

        self.assertEqual(stopped, case["stop"])
        if case["obligation"]:
            self.assertIsNotNone(self._obligation(worker))
            self.assertTrue(worker._shutdown_incomplete)
        else:
            self.assertIsNone(self._obligation(worker))
            if case["stop"]:
                self.assertFalse(worker._shutdown_incomplete)

    def test_stale_acknowledgement_cannot_satisfy_newer_obligation(self) -> None:
        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        first = self._obligation(worker)
        self.assertIsNotNone(first)
        store.end_session()
        self.assertTrue(wait_until(lambda: self._obligation(worker) is None, timeout=2.0))
        store.start_session(9876, sample_character())
        self.assertTrue(
            wait_until(
                lambda: worker._presence_active and self._obligation(worker) not in (None, first),
                timeout=2.0,
            )
        )
        newer = self._obligation(worker)
        worker._satisfy_cleanup_obligation(first)
        self.assertEqual(self._obligation(worker), newer)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))
        self.assertIsNone(self._obligation(worker))

    def test_new_lifecycle_starts_without_obligation(self) -> None:
        hub = IpcHub()
        store, _stop_event, worker = self._start_ipc_worker(hub)
        self.assertIsNone(self._obligation(worker))
        worker.start()
        self._await_first_publication(worker)
        self.assertIsNotNone(self._obligation(worker))
        self.assertTrue(worker.stop(timeout=1.0))
        self.assertIsNone(self._obligation(worker))


if __name__ == "__main__":
    unittest.main()
