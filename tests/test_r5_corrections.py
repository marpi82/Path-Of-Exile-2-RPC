"""Regression tests for overlapping Discord clear and shutdown reporting."""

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
    def __init__(
        self,
        *,
        reject_clears: bool = False,
        reject_updates_after: Optional[int] = None,
        reply_delay: float = 0.0,
        delay_clears_only: bool = False,
    ) -> None:
        self.writes: List[bytes] = []
        self.close_count = 0
        self.wait_closed_count = 0
        self.connect_count = 0
        self.reject_clears = reject_clears
        self.reject_updates_after = reject_updates_after
        self.reply_delay = reply_delay
        self.delay_clears_only = delay_clears_only
        self.activity_count = 0
        self.clear_write_obs: List[Dict[str, Any]] = []
        self.worker: Optional[RpcWorker] = None
        self.connected = threading.Event()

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
        if is_activity:
            self.activity_count += 1
        if is_clear and self.worker is not None:
            remaining = None
            deadline = self.worker._read_shutdown_deadline()
            if deadline is not None:
                remaining = deadline - time.monotonic()
            self.clear_write_obs.append(
                {
                    "shutdown": self.worker._stop_requested(),
                    "presence": self.worker._presence_active,
                    "remaining": remaining,
                }
            )
        nonce = payload.get("nonce")
        reject = False
        if is_clear and self.reject_clears:
            reject = True
        if (
            is_activity
            and self.reject_updates_after is not None
            and self.activity_count > self.reject_updates_after
        ):
            reject = True
        delay = self.reply_delay if (not self.delay_clears_only or is_clear) else 0.0

        def reply() -> None:
            if delay:
                time.sleep(delay)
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
                    ipc_frame(
                        {"cmd": "SET_ACTIVITY", "evt": None, "data": {}, "nonce": nonce}
                    )
                )

        if delay:
            threading.Thread(target=reply, daemon=True).start()
        else:
            reply()


class R5CorrectionTests(unittest.TestCase):
    def _start_ipc_worker(self, hub: IpcHub) -> Tuple[GameStateStore, threading.Event, RpcWorker]:
        store = GameStateStore()
        store.start_session(12345, sample_character())
        stop_event = threading.Event()

        async def fake_open(_path):
            hub.connect_count += 1
            reader = MemoryReader()
            writer = RecordingWriter(reader, hub)
            hub.connected.set()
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
            patch("rpc_worker.find_unix_ipc_path", lambda timeout: "/tmp/r5-fake-ipc"),
            patch("asyncio.open_unix_connection", fake_open),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        return store, stop_event, worker

    def _await_first_publication(self, worker: RpcWorker) -> None:
        self.assertTrue(
            wait_until(
                lambda: worker._presence_active and worker._last_published_revision == 1,
                timeout=2.0,
            ),
            "first SET_ACTIVITY was not acknowledged",
        )

    def _gate_connection_call(self, worker: RpcWorker, method_name: str):
        paused = threading.Event()
        release = threading.Event()
        original = getattr(worker._connection, method_name)

        def gated(*args, **kwargs):
            paused.set()
            if not release.wait(3.0):
                raise TimeoutError(f"{method_name} gate was not released")
            return original(*args, **kwargs)

        setattr(worker._connection, method_name, gated)
        self.addCleanup(release.set)
        return paused, release

    def _stop_after_gate(
        self,
        worker: RpcWorker,
        paused: threading.Event,
        release: threading.Event,
        *,
        timeout: float = 1.0,
    ) -> bool:
        self.assertTrue(paused.wait(2.0), "operation gate was not reached")
        self.assertTrue(worker._connected)
        self.assertTrue(worker._presence_active)
        result: Dict[str, Any] = {}

        def do_stop() -> None:
            result["ok"] = worker.stop(timeout=timeout)

        stopper = threading.Thread(target=do_stop, daemon=True)
        stopper.start()
        self.assertTrue(wait_until(worker._stop_requested, timeout=1.0), "stop was not requested")
        release.set()
        stopper.join(timeout + 1.0)
        self.assertIn("ok", result)
        worker._thread.join(2.0)
        self.assertFalse(worker._thread.is_alive())
        return bool(result["ok"])

    def test_rejected_idle_clear_overlapping_stop_reports_incomplete(self) -> None:
        hub = IpcHub(reject_clears=True)
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        paused, release = self._gate_connection_call(worker, "clear")
        store.end_session()
        stopped = self._stop_after_gate(worker, paused, release)
        self.assertFalse(stopped)
        self.assertTrue(worker._shutdown_incomplete)
        self.assertEqual(worker._last_published_revision, 1)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertEqual(hub.close_count, 1)
        self.assertEqual(hub.connect_count, 1)
        self.assertGreaterEqual(hub.wait_closed_count, 1)
        self.assertTrue(hub.clear_write_obs)
        self.assertTrue(hub.clear_write_obs[0]["shutdown"])
        self.assertTrue(hub.clear_write_obs[0]["presence"])
        self.assertGreater(hub.clear_write_obs[0]["remaining"], 0.5)

    def test_accepted_idle_clear_overlapping_stop_reports_success(self) -> None:
        hub = IpcHub()
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        paused, release = self._gate_connection_call(worker, "clear")
        store.end_session()
        stopped = self._stop_after_gate(worker, paused, release)
        self.assertTrue(stopped)
        self.assertFalse(worker._shutdown_incomplete)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertEqual(hub.close_count, 1)
        self.assertEqual(hub.connect_count, 1)

    def test_direct_shutdown_rejected_clear_reports_incomplete(self) -> None:
        hub = IpcHub(reject_clears=True)
        _store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        self.assertFalse(worker.stop(timeout=1.0))
        self.assertTrue(worker._shutdown_incomplete)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertFalse(worker._thread.is_alive())

    def test_delayed_rejected_idle_clear_during_stop_reports_incomplete(self) -> None:
        hub = IpcHub(reject_clears=True, reply_delay=0.09, delay_clears_only=True)
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        store.end_session()
        self.assertTrue(wait_until(lambda: len(clear_frames(hub.writes)) >= 1, timeout=2.0))
        self.assertFalse(worker.stop(timeout=1.0))
        self.assertTrue(worker._shutdown_incomplete)
        self.assertEqual(worker._last_published_revision, 1)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertEqual(hub.connect_count, 1)
        self.assertFalse(worker._thread.is_alive())

    def test_delayed_accepted_idle_clear_during_stop_reports_success(self) -> None:
        hub = IpcHub(reply_delay=0.09, delay_clears_only=True)
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        store.end_session()
        self.assertTrue(wait_until(lambda: len(clear_frames(hub.writes)) >= 1, timeout=2.0))
        self.assertTrue(worker.stop(timeout=1.0))
        self.assertFalse(worker._shutdown_incomplete)
        self.assertEqual(worker._last_published_revision, 2)
        self.assertEqual(len(clear_frames(hub.writes)), 1)

    def test_rejected_second_update_overlapping_stop_reports_incomplete(self) -> None:
        hub = IpcHub(reject_updates_after=1)
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        paused, release = self._gate_connection_call(worker, "update")
        store.update_character(sample_character(level="43"))
        stopped = self._stop_after_gate(worker, paused, release)
        self.assertFalse(stopped)
        self.assertTrue(worker._shutdown_incomplete)
        self.assertEqual(worker._last_published_revision, 1)
        self.assertEqual(len(activity_frames(hub.writes)), 2)
        self.assertEqual(len(clear_frames(hub.writes)), 0)
        self.assertEqual(hub.close_count, 1)
        self.assertEqual(hub.connect_count, 1)

    def test_accepted_second_update_overlapping_stop_clears_and_succeeds(self) -> None:
        hub = IpcHub()
        store, _stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        paused, release = self._gate_connection_call(worker, "update")
        store.update_character(sample_character(level="43"))
        stopped = self._stop_after_gate(worker, paused, release)
        self.assertTrue(stopped)
        self.assertFalse(worker._shutdown_incomplete)
        self.assertEqual(len(activity_frames(hub.writes)), 2)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertEqual(hub.close_count, 1)

    def test_ordinary_rejected_clear_retries_without_shutdown(self) -> None:
        hub = IpcHub(reject_clears=True)
        store, stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self._await_first_publication(worker)
        store.end_session()
        self.assertTrue(wait_until(lambda: hub.connect_count >= 2, timeout=1.5))
        hub.reject_clears = False
        self.assertTrue(
            wait_until(
                lambda: worker._last_published_revision == store.snapshot().revision
                and not worker._presence_active,
                timeout=2.0,
            )
        )
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))
        self.assertFalse(worker._shutdown_incomplete)


if __name__ == "__main__":
    unittest.main()
