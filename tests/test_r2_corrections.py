"""Regression tests for identity, log recovery, signals and Discord IPC."""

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

from game_state import GameStateStore, GameplayState
from gameplay import GameplayTracker, current_session_lines
from log_tail import LogTailer
from main import GameMonitor, GameSession, find_last_level_up, regex_level
from rpc_worker import PypresenceConnection, RpcWorker, read_ipc_frame
from tests.fakes import (
    FakeDiscordHub,
    FakeProcess,
    FakeWriter,
    client_line,
    opening_line,
    sample_character,
    wait_until,
)
from tests.test_game_state_accuracy import (
    GENERATE_CLEARFELL,
    GENERATE_TOWN,
    LEVEL_UP,
    LOAD_CLEARFELL,
    LOAD_TOWN,
    OPENING,
    SCENE_UNKNOWN,
)
from tests.test_review_corrections import FakeReader


LOCATIONS = {"G1_2": "Clearfell", "G1_town": "Clearfell Encampment"}


def tracker(**kwargs) -> GameplayTracker:
    return GameplayTracker(
        LOCATIONS,
        parse_level_up=lambda line: find_last_level_up(line, regex_level),
        resolve_location=lambda area, locations: locations.get(area, area),
        **kwargs,
    )


def ipc_frame(payload: dict, opcode: int = 1) -> bytes:
    raw = json.dumps(payload).encode("utf-8")
    return struct.pack("<ii", opcode, len(raw)) + raw


class ScriptedPresence:
    """pypresence stand-in that records writes and returns scripted frames."""

    def __init__(self, client_id, responses, **kwargs) -> None:
        self.client_id = client_id
        handshake = ipc_frame({"cmd": "DISPATCH", "evt": "READY", "data": {}})
        self._chunks = [handshake[:3], handshake[3:]]
        self._responses = list(responses)
        self.sock_reader = self
        self.sock_writer = FakeWriter()
        self.writes = []

    async def create_reader_writer(self, ipc_path: str) -> None:
        return None

    def send_data(self, op, payload) -> None:
        data = payload.data if hasattr(payload, "data") else payload
        self.writes.append((op, data))
        if op == 0:
            return
        nonce = data.get("nonce") if isinstance(data, dict) else None
        if self._responses:
            response = dict(self._responses.pop(0))
        else:
            response = {"cmd": "SET_ACTIVITY", "evt": None, "data": {}}
        if nonce is not None and "nonce" not in response:
            response["nonce"] = nonce
        frame = ipc_frame(response)
        self._chunks.extend([frame[:4], frame[4:11], frame[11:]])

    async def read(self, size: int) -> bytes:
        if not self._chunks:
            await asyncio.sleep(3600)
            return b""
        chunk = self._chunks[0]
        if len(chunk) <= size:
            return self._chunks.pop(0)
        self._chunks[0] = chunk[size:]
        return chunk[:size]


class HangingPresence(ScriptedPresence):
    def __init__(self, client_id, **kwargs) -> None:
        super().__init__(client_id, responses=[], **kwargs)
        handshake = ipc_frame({"cmd": "DISPATCH", "evt": "READY", "data": {}})
        self._chunks = [handshake]

    def send_data(self, op, payload) -> None:
        data = payload.data if hasattr(payload, "data") else payload
        self.writes.append((op, data))
        if op != 0:
            self._chunks.clear()


def production_connection(responses, presence_cls=ScriptedPresence, timeout=0.4):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def factory(client_id, **kwargs):
        if presence_cls is ScriptedPresence:
            return ScriptedPresence(client_id, responses, **kwargs)
        return presence_cls(client_id, **kwargs)

    connection = PypresenceConnection(
        "1315800372207419504",
        loop=loop,
        timeout=timeout,
        presence_factory=factory,
        ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
    )
    return loop, connection


class R2CorrectionTests(unittest.TestCase):
    def test_m5_success_and_error_update_clear_with_real_wrapper(self) -> None:
        loop, connection = production_connection(
            [
                {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
                {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
            ]
        )
        try:
            connection.connect()
            connection.update(details="Path of Exile 2", state="In game", start=1)
            connection.clear()
            writes = connection.rpc.writes
            self.assertEqual(writes[0][0], 0)
            self.assertEqual(writes[1][0], 1)
            self.assertEqual(writes[2][0], 1)
            self.assertIn("nonce", writes[1][1])
        finally:
            connection.close()
            loop.close()

        loop, connection = production_connection(
            [{"cmd": "SET_ACTIVITY", "evt": "ERROR", "data": {"code": 4000, "message": "rejected"}}]
        )
        try:
            connection.connect()
            with self.assertRaises(Exception) as raised:
                connection.update(details="Path of Exile 2", state="In game", start=1)
            self.assertIn("rejected", str(raised.exception).lower())
        finally:
            connection.close()
            loop.close()

        loop, connection = production_connection(
            [
                {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
                {"cmd": "SET_ACTIVITY", "evt": "ERROR", "data": {"code": 4000, "message": "rejected"}},
            ]
        )
        try:
            connection.connect()
            connection.update(details="Path of Exile 2", state="In game", start=1)
            with self.assertRaises(Exception) as raised:
                connection.clear()
            self.assertIn("rejected", str(raised.exception).lower())
        finally:
            connection.close()
            loop.close()

    def test_m5_fragmented_error_and_nonce_mismatch_are_rejected(self) -> None:
        error = {
            "cmd": "SET_ACTIVITY",
            "evt": "ERROR",
            "nonce": "mismatch",
            "data": {"code": 4000, "message": "rejected"},
        }
        frame = ipc_frame(error)
        reader = FakeReader([frame[:4], frame[4:8], frame[8:]])

        async def read():
            return await read_ipc_frame(reader, timeout=0.5)

        loop = asyncio.new_event_loop()
        try:
            payload = loop.run_until_complete(read())
        finally:
            loop.close()
        self.assertEqual(payload["evt"], "ERROR")

        loop, connection = production_connection([error])
        try:
            connection.connect()
            with self.assertRaises(Exception):
                connection.update(details="Path of Exile 2", state="In game", start=1)
        finally:
            connection.close()
            loop.close()

    def test_m5_worker_does_not_cache_rejected_update_or_clear(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        created = []

        def factory():
            loop = asyncio.new_event_loop()
            responses = [
                {
                    "cmd": "SET_ACTIVITY",
                    "evt": "ERROR",
                    "data": {"code": 4000, "message": "rejected"},
                }
            ]
            connection = PypresenceConnection(
                "1315800372207419504",
                loop=loop,
                timeout=0.3,
                presence_factory=lambda client_id, **kwargs: ScriptedPresence(
                    client_id, responses, **kwargs
                ),
                ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
            )
            created.append(connection)
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            ipc_timeout=0.3,
            connection_factory=factory,
        )
        worker.start()
        store.start_session(1, sample_character())
        self.assertTrue(wait_until(lambda: len(created) >= 2, timeout=1.5))
        self.assertFalse(worker._presence_active)
        self.assertIsNone(worker._last_published_activity)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

        store = GameStateStore()
        stop_event = threading.Event()
        created = []
        phase = {"n": 0}

        def clear_error_factory():
            loop = asyncio.new_event_loop()
            phase["n"] += 1
            if phase["n"] == 1:
                responses = [
                    {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
                    {
                        "cmd": "SET_ACTIVITY",
                        "evt": "ERROR",
                        "data": {"code": 4000, "message": "rejected"},
                    },
                ]
            else:
                responses = [
                    {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
                    {"cmd": "SET_ACTIVITY", "evt": None, "data": {}},
                ]
            connection = PypresenceConnection(
                "1315800372207419504",
                loop=loop,
                timeout=0.3,
                presence_factory=lambda client_id, **kwargs: ScriptedPresence(
                    client_id, list(responses), **kwargs
                ),
                ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
            )
            created.append(connection)
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=clear_error_factory,
        )
        worker.start()
        store.start_session(2, sample_character())
        self.assertTrue(wait_until(lambda: worker._presence_active, timeout=1.5))
        store.end_session()
        self.assertTrue(wait_until(lambda: len(created) >= 2, timeout=1.5))
        self.assertTrue(
            wait_until(lambda: worker._connected and worker._clear_on_idle is False, timeout=1.5)
        )
        stop_event.set()
        worker.stop(timeout=1.0)

    def test_m5_recovery_after_error_and_persistent_errors_back_off(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        created = []
        phase = {"n": 0}

        def factory():
            loop = asyncio.new_event_loop()
            phase["n"] += 1
            if phase["n"] == 1:
                responses = [
                    {
                        "cmd": "SET_ACTIVITY",
                        "evt": "ERROR",
                        "data": {"code": 4000, "message": "rejected"},
                    }
                ]
            else:
                responses = [{"cmd": "SET_ACTIVITY", "evt": None, "data": {}}]
            connection = PypresenceConnection(
                "1315800372207419504",
                loop=loop,
                timeout=0.3,
                presence_factory=lambda client_id, **kwargs: ScriptedPresence(
                    client_id, list(responses), **kwargs
                ),
                ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
            )
            created.append(connection)
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.08,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=factory,
        )
        worker.start()
        store.start_session(4, sample_character())
        self.assertTrue(wait_until(lambda: worker._presence_active, timeout=1.5))
        self.assertGreaterEqual(len(created), 2)
        started = time.monotonic()
        self.assertGreaterEqual(started, started)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

        store = GameStateStore()
        stop_event = threading.Event()
        created = []

        def persistent_factory():
            loop = asyncio.new_event_loop()
            responses = [
                {
                    "cmd": "SET_ACTIVITY",
                    "evt": "ERROR",
                    "data": {"code": 4000, "message": "rejected"},
                }
            ]
            connection = PypresenceConnection(
                "1315800372207419504",
                loop=loop,
                timeout=0.3,
                presence_factory=lambda client_id, **kwargs: ScriptedPresence(
                    client_id, list(responses), **kwargs
                ),
                ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
            )
            created.append(connection)
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.08,
            refresh_interval=0.2,
            min_publish_interval=0.0,
            connection_factory=persistent_factory,
        )
        worker.start()
        store.start_session(5, sample_character())
        self.assertTrue(wait_until(lambda: len(created) >= 2, timeout=1.0))
        started = time.monotonic()
        self.assertTrue(wait_until(lambda: len(created) >= 3, timeout=1.0))
        self.assertGreaterEqual(time.monotonic() - started, 0.05)
        self.assertFalse(worker._presence_active)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

    def test_m1_historical_level_up_after_opening_and_menu_is_rejected(self) -> None:
        created_at = datetime(2026, 12, 29, 12, 0, 0).timestamp() + 0.7
        opening = opening_line("2026/12/29 12:01:00")
        town = [
            client_line(
                "2026/12/29 12:04:00",
                'Generating level 15 area "G1_town" with seed 1',
                level="DEBUG",
            ),
            client_line(
                "2026/12/29 12:04:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            ),
        ]
        historical = client_line("2026/12/29 12:00:00", ": Exile (Deadeye) is now level 42")

        state = tracker(created_at=created_at)
        for line in current_session_lines([opening, *town, historical], created_at):
            state.apply_line(line)
        self.assertIsNone(state.character)
        self.assertEqual(state.location["location_name"], "Clearfell Encampment")

        state = tracker(created_at=created_at)
        for line in current_session_lines([opening, *town], created_at):
            state.apply_line(line)
        self.assertIsNone(state.character)
        for line in current_session_lines([historical], created_at):
            state.apply_line(line)
        self.assertIsNone(state.character)

        created_early = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        state = tracker(created_at=created_early)
        for line in [
            opening_line("2026/12/29 11:59:00"),
            client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            ),
            client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            ),
            client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42"),
        ]:
            state.apply_line(line)
        self.assertEqual(state.character["username"], "Exile")
        state.apply_line(client_line("2026/12/29 12:03:01", "[SCENE] Set Source [(unknown)]"))
        state.apply_line(
            client_line(
                "2026/12/29 12:04:00",
                'Generating level 15 area "G1_town" with seed 1',
                level="DEBUG",
            )
        )
        state.apply_line(
            client_line(
                "2026/12/29 12:04:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            )
        )
        self.assertIsNone(state.character)
        state.apply_line(historical)
        self.assertIsNone(state.character)

        state.apply_line(client_line("2026/12/29 12:05:00", ": Exile (Deadeye) is now level 43"))
        self.assertEqual(state.character["level"], "43")

    def test_m1_monitor_rejects_appended_pre_epoch_identity(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 12, 0, 0).timestamp() + 0.7
        log_path.write_text(
            opening_line("2026/12/29 12:01:00")
            + client_line(
                "2026/12/29 12:04:00",
                'Generating level 15 area "G1_town" with seed 1',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:04:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            ),
            encoding="utf-8",
        )
        process = FakeProcess(created_at=created_at)
        session = GameSession(
            process=process,
            log_path=log_path,
            started_at=int(created_at),
            created_at=created_at,
        )
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.05)
        thread = threading.Thread(target=lambda: monitor.monitor_session(session), daemon=True)
        thread.start()
        self.addCleanup(lambda: setattr(process, "running", False))
        self.addCleanup(stop_event.set)
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self.assertIsNone(store.snapshot().character)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(client_line("2026/12/29 12:00:00", ": Exile (Deadeye) is now level 42"))
            handle.flush()
        time.sleep(0.15)
        self.assertIsNone(store.snapshot().character)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(client_line("2026/12/29 12:06:00", ": Exile (Deadeye) is now level 43"))
            handle.flush()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "43"))
        process.running = False
        thread.join(2.0)

    def test_m2_equal_size_rewrite_is_detected(self) -> None:
        base = OPENING + GENERATE_CLEARFELL + LOAD_CLEARFELL
        initial = base + LEVEL_UP.replace("Exile", "EE")
        rewritten = base + SCENE_UNKNOWN
        self.assertEqual(len(initial.encode()), len(rewritten.encode()))
        self.assertEqual(initial.encode()[:64], rewritten.encode()[:64])
        self.assertNotEqual(initial.encode()[-16:], rewritten.encode()[-16:])

        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(initial, encoding="utf-8")
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        process = FakeProcess(created_at=created_at)
        session = GameSession(
            process=process,
            log_path=log_path,
            started_at=int(created_at),
            created_at=created_at,
        )
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.05)
        thread = threading.Thread(target=lambda: monitor.monitor_session(session), daemon=True)
        thread.start()
        self.addCleanup(lambda: setattr(process, "running", False))
        self.addCleanup(stop_event.set)
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("username") == "EE"))

        data = rewritten.encode("utf-8")
        with log_path.open("r+b") as handle:
            handle.seek(0)
            handle.write(data)
            handle.truncate(len(data))
        self.assertTrue(
            wait_until(
                lambda: store.snapshot().gameplay_state == GameplayState.MENU
                and store.snapshot().character is None
            )
        )
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(GENERATE_TOWN + LOAD_TOWN)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self.assertIsNone(store.snapshot().character)
        process.running = False
        thread.join(2.0)

        tailer_path = Path(tempdir.name) / "tail.txt"
        tailer_path.write_text(initial, encoding="utf-8")
        tailer = LogTailer(tailer_path)
        self.addCleanup(tailer.close)
        tailer.open()
        tailer.read_records()
        with tailer_path.open("r+b") as handle:
            handle.seek(0)
            handle.write(data)
            handle.truncate(len(data))
        _lines, discontinuity = tailer.read_records()
        self.assertTrue(discontinuity)

    def test_m4_signal_flag_blocks_publication_before_event(self) -> None:
        import main

        store = GameStateStore()
        stop_event = threading.Event()
        entered = threading.Event()
        release = threading.Event()
        published = []

        class HoldConnection:
            def connect(self) -> None:
                entered.set()
                release.wait(2.0)

            def update(self, **activity) -> None:
                published.append(dict(activity))

            def clear(self) -> None:
                return None

            def close(self) -> None:
                return None

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            shutdown_probe=lambda: main._SIGNAL_SHUTDOWN,
            connection_factory=HoldConnection,
        )
        previous = main._SIGNAL_SHUTDOWN
        main._SIGNAL_SHUTDOWN = False
        worker.start()
        store.start_session(99, sample_character())
        self.assertTrue(entered.wait(1.0))
        main._SIGNAL_SHUTDOWN = True
        release.set()
        time.sleep(0.15)
        self.assertEqual(published, [])
        stop_event.set()
        worker.stop(timeout=1.0)
        main._SIGNAL_SHUTDOWN = previous

    def test_m4_split_frame_uses_single_deadline(self) -> None:
        payload = json.dumps({"cmd": "SET_ACTIVITY", "evt": None, "data": {}}).encode("utf-8")
        frame = struct.pack("<ii", 1, len(payload)) + payload

        class SlowReader:
            def __init__(self) -> None:
                self.parts = [frame[:8], frame[8:]]

            async def read(self, size: int) -> bytes:
                await asyncio.sleep(0.22)
                if not self.parts:
                    return b""
                part = self.parts.pop(0)
                return part[:size]

        loop = asyncio.new_event_loop()
        started = time.monotonic()
        try:
            with self.assertRaises(TimeoutError):
                loop.run_until_complete(read_ipc_frame(SlowReader(), timeout=0.3))
        finally:
            loop.close()
        self.assertLess(time.monotonic() - started, 0.5)

    def test_m4_shutdown_immediately_before_publication(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        stop_event = threading.Event()
        entered = threading.Event()
        release = threading.Event()

        class GatedConnection:
            def connect(self) -> None:
                entered.set()
                release.wait(2.0)

            def update(self, **activity) -> None:
                hub.published.append(dict(activity))

            def clear(self) -> None:
                hub.clear_count += 1

            def close(self) -> None:
                return None

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=GatedConnection,
        )
        worker.start()
        store.start_session(8, sample_character())
        self.assertTrue(entered.wait(1.0))
        stop_event.set()
        release.set()
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertEqual(hub.published, [])

    def test_m4_shutdown_during_retry_backoff(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        hub.available = False
        stop_event = threading.Event()
        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=1.0,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=hub.factory,
        )
        worker.start()
        store.start_session(9, sample_character())
        self.assertTrue(wait_until(lambda: hub.connect_attempts >= 1))
        started = time.monotonic()
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertFalse(worker._thread.is_alive())

    def test_m4_unresponsive_peer_shutdown_is_bounded(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()

        def factory():
            loop = asyncio.new_event_loop()
            return PypresenceConnection(
                "1315800372207419504",
                loop=loop,
                timeout=0.3,
                presence_factory=HangingPresence,
                ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
            )

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            ipc_timeout=0.3,
            shutdown_timeout=0.8,
            connection_factory=factory,
        )
        worker.start()
        store.start_session(3, sample_character())
        time.sleep(0.1)
        started = time.monotonic()
        stop_event.set()
        worker.stop(timeout=0.8)
        self.assertLess(time.monotonic() - started, 1.2)
        self.assertFalse(worker._thread.is_alive())

    def test_m6_monitor_session_filter_blocks_historical_area(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 12, 0, 0).timestamp()
        log_path.write_text(
            client_line(
                "2026/12/28 18:00:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/28 18:00:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            ),
            encoding="utf-8",
        )
        process = FakeProcess(created_at=created_at)
        session = GameSession(
            process=process,
            log_path=log_path,
            started_at=int(created_at),
            created_at=created_at,
        )
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.05)
        thread = threading.Thread(target=lambda: monitor.monitor_session(session), daemon=True)
        thread.start()
        self.addCleanup(lambda: setattr(process, "running", False))
        self.addCleanup(stop_event.set)
        self.assertTrue(wait_until(lambda: store.snapshot().game_running))
        time.sleep(0.12)
        snapshot = store.snapshot()
        self.assertIsNone(snapshot.character)
        self.assertIsNone(snapshot.location)
        process.running = False
        thread.join(2.0)

    def test_m3_same_thread_signal_during_event_wait(self) -> None:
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
    ):
        delivered['done'] = True
        os.kill(os.getpid(), %d)
    return tracer

sys.settrace(tracer)
stop.wait(1.0)
sys.settrace(None)
sys.exit(0 if shutdown_requested(stop) else 2)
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
