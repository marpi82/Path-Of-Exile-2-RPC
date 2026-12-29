"""Regression tests for process identity boundaries and shutdown deadlines."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import patch

from game_state import FALLBACK_DETAILS, GameStateStore, GameplayState, build_activity
from log_tail import LogTailer
from main import GameMonitor, GameSession, find_last_level_up, regex_level
from rpc_worker import PypresenceConnection, RpcWorker
from tests.fakes import FakeProcess, client_line, opening_line, sample_character, wait_until
from tests.test_game_state_accuracy import (
    GENERATE_CLEARFELL,
    GENERATE_TOWN,
    LOAD_CLEARFELL,
    LOAD_TOWN,
    LOGIN,
    OPENING,
    SCENE_UNKNOWN,
)
from tests.test_r2_corrections import ScriptedPresence, production_connection


LOCATIONS = {"G1_2": "Clearfell", "G1_town": "Clearfell Encampment"}
CREATED_AT = datetime(2026, 12, 29, 11, 0, 0).timestamp() + 0.7
LEVEL_1202 = client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42")
LEVEL_1203 = client_line("2026/12/29 12:03:01", ": Exile (Deadeye) is now level 42")
LEVEL_1206 = client_line("2026/12/29 12:06:00", ": Exile (Deadeye) is now level 43")
LEVEL_1302 = client_line("2026/12/29 13:02:00", ": Exile (Deadeye) is now level 44")
OPENING_1200 = opening_line("2026/12/29 12:00:00")
INITIAL = OPENING + GENERATE_CLEARFELL + LOAD_CLEARFELL + LEVEL_1202
TOWN = GENERATE_TOWN + LOAD_TOWN
MENU = SCENE_UNKNOWN
OLDER_OPENING = OPENING
STALE = LEVEL_1202
FRESH = LEVEL_1206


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
        self.closed = False
        self.wait_closed_called = False

    def write(self, data: bytes) -> None:
        payload = bytes(data)
        self.hub.writes.append(payload)
        self.hub.on_write(payload, self.reader)

    def close(self) -> None:
        self.closed = True
        self.hub.close_count += 1
        if self.hub.close_error is not None:
            raise self.hub.close_error

    async def wait_closed(self) -> None:
        self.wait_closed_called = True
        self.hub.wait_closed_count += 1
        if self.hub.wait_closed_hang:
            await asyncio.sleep(5.0)


class IpcHub:
    def __init__(self) -> None:
        self.writes: List[bytes] = []
        self.close_count = 0
        self.wait_closed_count = 0
        self.close_error: Optional[BaseException] = None
        self.wait_closed_hang = False
        self.reply = True
        self.writer: Optional[RecordingWriter] = None
        self.reader: Optional[MemoryReader] = None
        self.connected = threading.Event()

    def on_write(self, data: bytes, reader: MemoryReader) -> None:
        if not self.reply or len(data) < 8:
            return
        opcode, length = struct.unpack("<ii", data[:8])
        payload = json.loads(data[8 : 8 + length].decode("utf-8"))
        if opcode == 0:
            reader.feed(ipc_frame({"cmd": "DISPATCH", "evt": "READY", "data": {}}))
            return
        nonce = payload.get("nonce")
        reader.feed(
            ipc_frame({"cmd": "SET_ACTIVITY", "evt": None, "data": {}, "nonce": nonce})
        )


class InstrumentedStore(GameStateStore):
    def __init__(self) -> None:
        super().__init__()
        self.starts: List[Any] = []
        self.writes: List[Any] = []
        self.ends: List[Any] = []
        self.snapshots_before_end: List[Any] = []

    def start_session(self, *args, **kwargs):
        state = super().start_session(*args, **kwargs)
        self.starts.append(state)
        return state

    def apply_gameplay(self, **kwargs):
        state = super().apply_gameplay(**kwargs)
        self.writes.append(state)
        return state

    def end_session(self):
        self.snapshots_before_end.append(self.snapshot())
        state = super().end_session()
        self.ends.append(state)
        return state


class R4CorrectionTests(unittest.TestCase):
    def _session(self, log_path: Path, process: Optional[FakeProcess] = None) -> tuple:
        process = process or FakeProcess(pid=4242, created_at=CREATED_AT)
        session = GameSession(
            process=process,
            log_path=log_path,
            started_at=int(CREATED_AT),
            created_at=CREATED_AT,
        )
        return process, session

    def _drive_monitor(
        self,
        log_path: Path,
        actions: List[Callable[[], None]],
        *,
        process: Optional[FakeProcess] = None,
        monitor: Optional[GameMonitor] = None,
        store: Optional[InstrumentedStore] = None,
        stop_event: Optional[threading.Event] = None,
        use_run: bool = False,
        waiter: Optional[Callable[[], Optional[GameSession]]] = None,
    ) -> Dict[str, Any]:
        store = store or InstrumentedStore()
        stop_event = stop_event or threading.Event()
        process, session = self._session(log_path, process)
        monitor = monitor or GameMonitor(
            store,
            stop_event,
            locations=LOCATIONS,
            poll_interval=0.0,
            detect_interval=0.0,
            session_waiter=waiter,
        )
        observed: Dict[str, Any] = {
            "entry_snapshots": [],
            "reads": [],
            "error": None,
            "actions_done": 0,
        }
        real_read = LogTailer.read_records
        action_index = {"n": 0}
        finished_actions = threading.Event()

        def wrapped(tailer: LogTailer):
            observed["entry_snapshots"].append(store.snapshot())
            if observed["reads"]:
                if action_index["n"] < len(actions):
                    actions[action_index["n"]]()
                    action_index["n"] += 1
                    observed["actions_done"] = action_index["n"]
                elif not finished_actions.is_set():
                    finished_actions.set()
                    process.running = False
                    stop_event.set()
            lines, lost = real_read(tailer)
            observed["reads"].append((list(lines), lost, store.snapshot()))
            return lines, lost

        def runner() -> None:
            try:
                with patch.object(LogTailer, "read_records", wrapped):
                    if use_run:
                        monitor.run(max_sessions=1)
                    else:
                        monitor.monitor_session(session)
            except Exception as exc:  # noqa: BLE001
                observed["error"] = exc

        thread = threading.Thread(target=runner, daemon=True)
        thread.start()
        self.assertTrue(
            wait_until(lambda: finished_actions.is_set() or observed["error"] is not None, timeout=3.0),
            "monitor did not finish scripted polls",
        )
        thread.join(2.0)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(observed["error"])
        observed["store"] = store
        observed["process"] = process
        observed["session"] = session
        observed["monitor"] = monitor
        observed["final"] = (
            store.snapshots_before_end[-1] if store.snapshots_before_end else store.snapshot()
        )
        return observed

    def _assert_attached(self, log_path: Path) -> None:
        log_path.write_text(INITIAL, encoding="utf-8")

    def _town_neutral(self, snapshot) -> None:
        self.assertIsNone(snapshot.character)
        self.assertEqual((snapshot.location or {}).get("location_name"), "Clearfell Encampment")
        self.assertEqual((snapshot.location or {}).get("location_level"), "15")
        activity = build_activity(snapshot)
        self.assertEqual(activity["details"], FALLBACK_DETAILS)
        self.assertNotIn("small_image", activity)

    def test_a1_combined_menu_and_older_opening_keeps_identity_unknown(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        self._assert_attached(log_path)

        def append(text: str) -> Callable[[], None]:
            def _write() -> None:
                with log_path.open("a", encoding="utf-8") as handle:
                    handle.write(text)
                    handle.flush()

            return _write

        observed = self._drive_monitor(
            log_path,
            [append(MENU + OLDER_OPENING), append(TOWN), append(STALE), append(FRESH)],
        )
        snaps = observed["entry_snapshots"]
        self.assertGreaterEqual(len(snaps), 6)
        self.assertEqual((snaps[1].character or {}).get("level"), "42")
        self.assertEqual(snaps[2].gameplay_state, GameplayState.MENU)
        self.assertIsNone(snaps[2].character)
        self.assertEqual((snaps[3].location or {}).get("location_level"), "15")
        self._town_neutral(snaps[4])
        self.assertEqual((observed["final"].character or {}).get("level"), "43")

    def test_a2_poll_grouping_login_replacement_and_distinct_opening(self) -> None:
        items = [MENU, OLDER_OPENING, TOWN, STALE]
        partitions = []
        for mask in range(8):
            groups = [items[0]]
            for index, item in enumerate(items[1:], start=1):
                if mask & (1 << (index - 1)):
                    groups.append(item)
                else:
                    groups[-1] += item
            partitions.append(groups)

        for groups in partitions:
            with self.subTest(groups=len(groups), joined=[len(g) for g in groups]):
                tempdir = tempfile.TemporaryDirectory()
                self.addCleanup(tempdir.cleanup)
                log_path = Path(tempdir.name) / "Client.txt"
                log_path.write_text(INITIAL, encoding="utf-8")

                def make_append(text: str, path: Path = log_path) -> Callable[[], None]:
                    def _write() -> None:
                        with path.open("a", encoding="utf-8") as handle:
                            handle.write(text)
                            handle.flush()

                    return _write

                actions = [make_append(group) for group in groups]
                actions.append(make_append(FRESH))
                observed = self._drive_monitor(log_path, actions)
                snaps = observed["entry_snapshots"]
                stale_snap = snaps[1 + len(groups)]
                self._town_neutral(stale_snap)
                self.assertEqual((observed["final"].character or {}).get("level"), "43")

        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")

        def append_login() -> None:
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(LOGIN + OLDER_OPENING)
                handle.flush()

        def append_town() -> None:
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(TOWN)
                handle.flush()

        def append_stale() -> None:
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(STALE)
                handle.flush()

        def append_fresh() -> None:
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(FRESH)
                handle.flush()

        observed = self._drive_monitor(
            log_path, [append_login, append_town, append_stale, append_fresh]
        )
        self._town_neutral(observed["entry_snapshots"][4])
        self.assertEqual((observed["final"].character or {}).get("level"), "43")

        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")

        def replace_menu_opening() -> None:
            replacement = Path(tempdir.name) / "Client.repl.txt"
            replacement.write_text(INITIAL + MENU + OLDER_OPENING, encoding="utf-8")
            os.replace(replacement, log_path)

        observed = self._drive_monitor(
            log_path, [replace_menu_opening, append_town, append_stale, append_fresh]
        )
        self._town_neutral(observed["entry_snapshots"][4])
        self.assertEqual((observed["final"].character or {}).get("level"), "43")

        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(
            INITIAL + MENU + OPENING_1200 + TOWN + STALE,
            encoding="utf-8",
        )
        observed = self._drive_monitor(log_path, [append_fresh])
        self._town_neutral(observed["entry_snapshots"][1])
        self.assertEqual((observed["final"].character or {}).get("level"), "43")

    def test_a3_ambiguity_area_isolation_and_menu_boundary(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")

        def append(text: str) -> Callable[[], None]:
            def _write() -> None:
                with log_path.open("a", encoding="utf-8") as handle:
                    handle.write(text)
                    handle.flush()

            return _write

        observed = self._drive_monitor(
            log_path,
            [append(MENU), append(TOWN), append(LEVEL_1203), append(FRESH)],
        )
        self._town_neutral(observed["entry_snapshots"][4])
        self.assertEqual((observed["final"].character or {}).get("level"), "43")

        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        prefix = client_line(
            "2026/12/29 12:01:00",
            'Generating level 2 area "G1_2" with seed 99',
            level="DEBUG",
        )
        log_path.write_text(prefix + OPENING + LOAD_CLEARFELL, encoding="utf-8")
        observed = self._drive_monitor(log_path, [])
        location = observed["final"].location or {}
        self.assertEqual(location.get("location_name"), "Clearfell")
        self.assertNotEqual(location.get("location_level"), "2")

        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")
        store = InstrumentedStore()
        stop_event = threading.Event()
        process, session = self._session(log_path)
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.0)
        observed = self._drive_monitor(
            log_path,
            [append(MENU), append(LOGIN)],
            process=process,
            monitor=monitor,
            store=store,
            stop_event=stop_event,
        )
        boundary = monitor._identity_for(session)
        menu_epoch = datetime(2026, 12, 29, 12, 3, 1).timestamp()
        self.assertGreaterEqual(boundary.epoch, menu_epoch)
        self.assertEqual(observed["entry_snapshots"][2].gameplay_state, GameplayState.MENU)
        self.assertEqual(observed["entry_snapshots"][3].revision, observed["entry_snapshots"][2].revision)

    def test_b1_failed_reopen_keeps_same_session_and_boundary(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")
        store = InstrumentedStore()
        stop_event = threading.Event()
        process, session = self._session(log_path)
        waiter_calls = {"n": 0}

        def waiter() -> Optional[GameSession]:
            waiter_calls["n"] += 1
            if waiter_calls["n"] > 2:
                return None
            return session

        monitor = GameMonitor(
            store,
            stop_event,
            locations=LOCATIONS,
            poll_interval=0.0,
            detect_interval=0.0,
            session_waiter=waiter,
        )
        injected = {"count": 0, "armed": False}
        real_open = Path.open

        def patched_open(path_self: Path, mode: str = "r", *args, **kwargs):
            if injected["armed"] and path_self == log_path and "b" in str(mode):
                injected["armed"] = False
                injected["count"] += 1
                raise PermissionError("injected reopen failure")
            return real_open(path_self, mode, *args, **kwargs)

        error: Dict[str, Any] = {"exc": None}
        reads_after_fail: List[str] = []
        real_read = LogTailer.read_records
        saw_menu = threading.Event()
        recovered = threading.Event()
        saw_fresh = threading.Event()
        stage = {"n": 0}

        def wrapped(tailer: LogTailer):
            snap = store.snapshot()
            if snap.gameplay_state == GameplayState.MENU and snap.character is None:
                saw_menu.set()
            if stage["n"] == 0 and saw_menu.is_set() and injected["count"] == 0:
                replacement = Path(tempdir.name) / "Client.repl.txt"
                replacement.write_text(TOWN + STALE, encoding="utf-8")
                injected["armed"] = True
                os.replace(replacement, log_path)
                stage["n"] = 1
            lines, lost = real_read(tailer)
            if injected["count"] == 1 and lines:
                reads_after_fail.extend(lines)
                recovered.set()
            snap = store.snapshot()
            if (snap.character or {}).get("level") == "43":
                saw_fresh.set()
                process.running = False
                stop_event.set()
            return lines, lost

        def runner() -> None:
            try:
                with patch.object(Path, "open", patched_open), patch.object(
                    LogTailer, "read_records", wrapped
                ):
                    monitor.run(max_sessions=2)
            except Exception as exc:  # noqa: BLE001
                error["exc"] = exc

        thread = threading.Thread(target=runner, daemon=True)
        thread.start()
        self.addCleanup(lambda: setattr(process, "running", False))
        self.addCleanup(stop_event.set)
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        with real_open(log_path, "a", encoding="utf-8") as handle:
            handle.write(MENU)
            handle.flush()
        self.assertTrue(saw_menu.wait(2.0))
        self.assertTrue(wait_until(lambda: injected["count"] == 1, timeout=2.0))
        self.assertTrue(
            wait_until(
                lambda: store.snapshot().gameplay_state == GameplayState.UNKNOWN
                or recovered.is_set(),
                timeout=2.0,
            )
        )
        self.assertTrue(recovered.wait(2.0), "replacement T+S was not read after the injected failure")
        self.assertEqual(injected["count"], 1)
        self.assertTrue(any("G1_town" in line for line in reads_after_fail))
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self._town_neutral(store.snapshot())
        session_id = store.starts[0].session_id
        session_start = store.starts[0].session_start
        self.assertEqual(store.snapshot().session_id, session_id)
        self.assertEqual(store.snapshot().session_start, session_start)
        self.assertEqual(len(store.starts), 1)
        self.assertEqual(store.ends, [])
        with real_open(log_path, "a", encoding="utf-8") as handle:
            handle.write(FRESH)
            handle.flush()
        self.assertTrue(saw_fresh.wait(2.0))
        thread.join(2.0)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(error["exc"])
        self.assertEqual(waiter_calls["n"], 1)
        self.assertEqual(len(store.starts), 1)
        self.assertEqual(len(store.ends), 1)
        self.assertEqual((store.snapshots_before_end[-1].character or {}).get("level"), "43")

    def test_b2_forced_reattachment_preserves_same_process_boundary(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")
        store = InstrumentedStore()
        stop_event = threading.Event()
        process, session = self._session(log_path)
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.0)
        thread = threading.Thread(target=lambda: monitor.monitor_session(session), daemon=True)
        thread.start()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(MENU)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: store.snapshot().gameplay_state == GameplayState.MENU
                and store.snapshot().character is None
            )
        )
        boundary = monitor._identity_boundary
        self.assertIsNotNone(boundary)
        epoch = boundary.epoch
        self.assertIsNotNone(epoch)
        stop_event.set()
        thread.join(2.0)
        store.end_session()
        stop_event.clear()
        process2 = FakeProcess(pid=4242, created_at=CREATED_AT)
        session2 = GameSession(
            process=process2,
            log_path=log_path,
            started_at=int(CREATED_AT),
            created_at=CREATED_AT,
        )
        log_path.write_text(TOWN + STALE, encoding="utf-8")
        thread2 = threading.Thread(target=lambda: monitor.monitor_session(session2), daemon=True)
        thread2.start()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self._town_neutral(store.snapshot())
        self.assertIs(monitor._identity_boundary, boundary)
        self.assertEqual(monitor._identity_boundary.epoch, epoch)
        process2.running = False
        thread2.join(2.0)

    def test_b3_new_process_gets_fresh_boundary(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(INITIAL, encoding="utf-8")
        store = InstrumentedStore()
        stop_event = threading.Event()
        process, session = self._session(log_path)
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.0)
        thread = threading.Thread(target=lambda: monitor.monitor_session(session), daemon=True)
        thread.start()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(MENU)
            handle.flush()
        self.assertTrue(wait_until(lambda: store.snapshot().gameplay_state == GameplayState.MENU))
        old_boundary = monitor._identity_for(session)
        stop_event.set()
        thread.join(2.0)
        store.end_session()
        stop_event.clear()

        created_new = datetime(2026, 12, 29, 13, 0, 0).timestamp()
        process_new = FakeProcess(pid=4242, created_at=created_new)
        session_new = GameSession(
            process=process_new,
            log_path=log_path,
            started_at=int(created_new),
            created_at=created_new,
        )
        boundary = monitor._identity_for(session_new)
        self.assertIsNot(boundary, old_boundary)
        self.assertIsNone(boundary.epoch)
        log_path.write_text(
            opening_line("2026/12/29 12:59:00") + TOWN + LEVEL_1302,
            encoding="utf-8",
        )
        thread_new = threading.Thread(
            target=lambda: monitor.monitor_session(session_new), daemon=True
        )
        thread_new.start()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "44"))
        self.assertNotEqual(store.snapshot().session_start, int(CREATED_AT))
        process_new.running = False
        thread_new.join(2.0)

        store.end_session()
        process_pid = FakeProcess(pid=4343, created_at=created_new)
        session_pid = GameSession(
            process=process_pid,
            log_path=log_path,
            started_at=int(created_new),
            created_at=created_new,
        )
        pid_boundary = monitor._identity_for(session_pid)
        self.assertIsNot(pid_boundary, boundary)
        self.assertIsNone(pid_boundary.epoch)

    def _start_ipc_worker(self, hub: IpcHub, store: Optional[GameStateStore] = None, **kwargs):
        store = store or GameStateStore()
        if not store.snapshot().game_running:
            store.start_session(1, sample_character())
        stop_event = threading.Event()

        async def fake_open(_path):
            reader = MemoryReader()
            writer = RecordingWriter(reader, hub)
            hub.reader = reader
            hub.writer = writer
            hub.connected.set()
            return reader, writer

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=30.0,
            min_publish_interval=0.0,
            **kwargs,
        )
        patches = [
            patch("rpc_worker.find_unix_ipc_path", lambda timeout: "/tmp/r4-fake-ipc"),
            patch("asyncio.open_unix_connection", fake_open),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.addCleanup(lambda: hub.connected.clear())
        return store, stop_event, worker

    def test_d1_expired_admission_does_not_write_activity(self) -> None:
        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        paused = threading.Event()
        release = threading.Event()
        orig_begin = worker._begin_publication

        def gated_begin() -> bool:
            admitted = orig_begin()
            if admitted:
                paused.set()
                if not release.wait(3.0):
                    raise TimeoutError("publication gate was not released")
            return admitted

        worker._begin_publication = gated_begin
        worker.start()
        self.addCleanup(release.set)
        self.assertTrue(paused.wait(2.0), "did not pause after admission")
        self.assertEqual(worker._publication_inflight, 1)
        self.assertEqual(len(activity_frames(hub.writes)), 0)
        self.assertEqual(decode_frames(hub.writes)[0][0], 0)
        self.assertFalse(worker.stop(timeout=0))
        self.assertTrue(worker._shutdown_incomplete)
        release.set()
        worker._thread.join(2.0)
        self.assertFalse(worker._thread.is_alive())
        self.assertEqual(activity_frames(hub.writes), [])
        self.assertEqual(clear_frames(hub.writes), [])
        self.assertEqual(hub.close_count, 1)
        self.assertEqual(worker._publication_inflight, 0)
        self.assertTrue(worker._loop is None or worker._loop.is_closed())
        self.assertEqual(worker._last_published_revision, -1)
        self.assertIsNone(worker._last_published_activity)
        self.assertEqual(worker._last_publish_monotonic, 0.0)
        self.assertTrue(worker._shutdown_incomplete)

    def test_d2_deadline_during_serialization_blocks_activity_and_clear(self) -> None:
        from pypresence.baseclient import BaseClient

        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        reached = threading.Event()
        release = threading.Event()
        orig_send = BaseClient.send_data
        gated = {"done": False}

        def wrapped(client, op, payload):
            data = payload.data if hasattr(payload, "data") else payload
            activity = None
            if isinstance(data, dict):
                activity = (data.get("args") or {}).get("activity")
            if not gated["done"] and op == 1 and isinstance(activity, dict):
                gated["done"] = True
                reached.set()
                if not release.wait(3.0):
                    raise TimeoutError("serializer gate was not released")
            return orig_send(client, op, payload)

        worker.start()
        self.addCleanup(release.set)
        self.assertTrue(wait_until(lambda: len(activity_frames(hub.writes)) == 1, timeout=2.0))
        with patch.object(BaseClient, "send_data", wrapped):
            store.start_session(2, sample_character(level="43"))
            self.assertTrue(reached.wait(2.0), "serializer gate was not reached")
            self.assertFalse(worker.stop(timeout=0))
            release.set()
            worker._thread.join(2.0)
        self.assertEqual(len(activity_frames(hub.writes)), 1)
        self.assertFalse(worker._thread.is_alive())

        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        reached = threading.Event()
        release = threading.Event()
        gated = {"done": False}

        def wrapped_clear(client, op, payload):
            data = payload.data if hasattr(payload, "data") else payload
            activity = (data.get("args") or {}).get("activity") if isinstance(data, dict) else "missing"
            if not gated["done"] and op == 1 and activity is None:
                gated["done"] = True
                reached.set()
                if not release.wait(3.0):
                    raise TimeoutError("clear serializer gate was not released")
            return orig_send(client, op, payload)

        worker.start()
        self.addCleanup(release.set)
        self.assertTrue(wait_until(lambda: len(activity_frames(hub.writes)) == 1, timeout=2.0))
        with patch.object(BaseClient, "send_data", wrapped_clear):
            store.end_session()
            self.assertTrue(reached.wait(2.0), "clear serializer gate was not reached")
            self.assertFalse(worker.stop(timeout=0))
            release.set()
            worker._thread.join(2.0)
        self.assertEqual(clear_frames(hub.writes), [])

    def test_d3_expired_standalone_deadline_skips_send_data(self) -> None:
        loop, connection = production_connection(
            [{"cmd": "SET_ACTIVITY", "evt": None, "data": {}}]
        )
        self.addCleanup(loop.close)
        connection.connect()
        presence = connection.rpc
        before = len(presence.writes)
        connection.set_shutdown_deadline(time.monotonic() - 0.01)
        with self.assertRaises(TimeoutError):
            connection.update(details="Exile", state="In game", start=1)
        self.assertEqual(len(presence.writes), before)
        with self.assertRaises(TimeoutError):
            connection.clear()
        self.assertEqual(len(presence.writes), before)
        connection.close()

    def test_d4_positive_budget_allows_admitted_write_then_cleanup(self) -> None:
        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        paused = threading.Event()
        release = threading.Event()
        orig_begin = worker._begin_publication

        def gated_begin() -> bool:
            admitted = orig_begin()
            if admitted:
                paused.set()
                if not release.wait(3.0):
                    raise TimeoutError("publication gate was not released")
            return admitted

        worker._begin_publication = gated_begin
        worker.start()
        self.addCleanup(release.set)
        self.assertTrue(paused.wait(2.0))
        stop_result: Dict[str, Any] = {}

        def do_stop() -> None:
            stop_result["ok"] = worker.stop(timeout=2.0)

        stopper = threading.Thread(target=do_stop)
        stopper.start()
        self.assertTrue(wait_until(stop_event.is_set, timeout=1.0))
        store.start_session(9, sample_character(level="50"))
        release.set()
        stopper.join(2.0)
        self.assertTrue(stop_result.get("ok"))
        self.assertEqual(len(activity_frames(hub.writes)), 1)
        self.assertEqual(len(clear_frames(hub.writes)), 1)
        self.assertEqual(hub.close_count, 1)
        self.assertGreaterEqual(hub.wait_closed_count, 1)
        self.assertFalse(worker._thread.is_alive())
        self.assertEqual(worker._publication_inflight, 0)
        details = [
            ((frame.get("args") or {}).get("activity") or {}).get("details")
            for frame in activity_frames(hub.writes)
        ]
        self.assertTrue(all("Lvl 50" not in (detail or "") for detail in details))

    def test_d5_connecting_and_repeated_stop_cannot_extend_deadline(self) -> None:
        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        paused = threading.Event()
        release = threading.Event()

        from pypresence.baseclient import BaseClient

        orig_create = BaseClient.create_reader_writer

        async def gated_create(client, path):
            await orig_create(client, path)
            paused.set()
            while not release.is_set():
                await asyncio.sleep(0.01)

        with patch.object(BaseClient, "create_reader_writer", gated_create):
            worker.start()
            self.addCleanup(release.set)
            self.assertTrue(paused.wait(2.0), "did not pause after stream creation")
            self.assertIsNotNone(hub.writer)
            self.assertFalse(worker.stop(timeout=0))
            release.set()
            worker._thread.join(2.0)
        self.assertEqual(hub.writes, [])
        self.assertGreaterEqual(hub.close_count, 1)

        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        paused = threading.Event()
        release = threading.Event()
        orig_begin = worker._begin_publication

        def gated_begin() -> bool:
            admitted = orig_begin()
            if admitted:
                paused.set()
                if not release.wait(3.0):
                    raise TimeoutError("publication gate was not released")
            return admitted

        worker._begin_publication = gated_begin
        worker.start()
        self.addCleanup(release.set)
        self.assertTrue(paused.wait(2.0))
        self.assertFalse(worker.stop(timeout=0))
        deadline = worker._shutdown_deadline
        worker.stop(timeout=0.1)
        self.assertEqual(worker._shutdown_deadline, deadline)
        stop_result: Dict[str, Any] = {}

        def do_stop() -> None:
            stop_result["ok"] = worker.stop(timeout=2.0)

        threading.Thread(target=do_stop, daemon=True).start()
        self.assertEqual(worker._shutdown_deadline, deadline)
        release.set()
        worker._thread.join(2.0)
        self.assertEqual(activity_frames(hub.writes), [])

    def test_d6_incomplete_cleanup_and_lock_held_signals(self) -> None:
        hub = IpcHub()
        hub.close_error = RuntimeError("writer close failed")
        store, stop_event, worker = self._start_ipc_worker(hub, ipc_timeout=0.2)
        worker.start()
        self.assertTrue(wait_until(lambda: len(activity_frames(hub.writes)) == 1, timeout=2.0))
        self.assertFalse(worker.stop(timeout=1.0))
        self.assertTrue(worker._shutdown_incomplete)

        hub = IpcHub()
        hub.wait_closed_hang = True
        store, stop_event, worker = self._start_ipc_worker(hub, ipc_timeout=0.2)
        worker.start()
        self.assertTrue(wait_until(lambda: len(activity_frames(hub.writes)) == 1, timeout=2.0))
        started = time.monotonic()
        self.assertFalse(worker.stop(timeout=0.4))
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertTrue(worker._shutdown_incomplete)

        hub = IpcHub()
        store, stop_event, worker = self._start_ipc_worker(hub)
        worker.start()
        self.assertTrue(wait_until(lambda: len(activity_frames(hub.writes)) == 1, timeout=2.0))
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertFalse(worker._shutdown_incomplete)
        self.assertGreaterEqual(hub.wait_closed_count, 1)

        for signum in (signal.SIGINT, signal.SIGTERM):
            script = r"""
import os, signal, sys, threading
sys.path.insert(0, %r)
from main import install_signal_handlers, shutdown_requested
stop = threading.Event()
install_signal_handlers(stop)
delivered = {'done': False}

def tracer(frame, event, arg):
    if (
        not delivered['done']
        and event == 'line'
        and frame.f_code.co_name == 'wait'
        and frame.f_code.co_filename.endswith('threading.py')
        and getattr(getattr(stop, '_cond', None), '_lock', None) is not None
        and stop._cond._lock.locked()
    ):
        delivered['done'] = True
        os.kill(os.getpid(), %d)
    return tracer

sys.settrace(tracer)
stop.wait(1.0)
sys.settrace(None)
sys.exit(0 if delivered['done'] and shutdown_requested(stop) else 2)
""" % (str(Path(__file__).resolve().parents[1]), int(signum))
            completed = subprocess.run(
                [sys.executable, "-c", script],
                cwd=str(Path(__file__).resolve().parents[1]),
                capture_output=True,
                text=True,
                timeout=3,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)


if __name__ == "__main__":
    unittest.main()
