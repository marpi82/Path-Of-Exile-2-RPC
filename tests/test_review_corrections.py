"""Regression tests for identity, log tailing, reconnect and shutdown."""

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

import psutil

from game_state import FALLBACK_DETAILS, GameStateStore, GameplayState, build_activity
from gameplay import GameplayTracker, current_session_lines, split_complete_records
from log_tail import LogTailer
from main import (
    GameMonitor,
    GameSession,
    find_last_level_up,
    load_locations,
    process_is_running,
    regex_level,
)
from rpc_worker import PypresenceConnection, RpcWorker, read_exactly, read_ipc_frame
from tests.fakes import (
    FakeDiscordHub,
    FakeProcess,
    FakeWriter,
    client_line,
    opening_line,
    sample_character,
    wait_until,
)


LOCATIONS = {"G1_2": "Clearfell", "G1_town": "Clearfell Encampment"}


def tracker(**kwargs) -> GameplayTracker:
    return GameplayTracker(
        LOCATIONS,
        parse_level_up=lambda line: find_last_level_up(line, regex_level),
        resolve_location=lambda area, locations: locations.get(area, area),
        **kwargs,
    )


class FakeReader:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = list(chunks)

    async def read(self, size: int) -> bytes:
        if not self.chunks:
            return b""
        chunk = self.chunks[0]
        if len(chunk) <= size:
            return self.chunks.pop(0)
        self.chunks[0] = chunk[size:]
        return chunk[:size]


class ReviewCorrectionTests(unittest.TestCase):
    def test_h1_chat_cannot_establish_or_replace_identity(self) -> None:
        state = tracker()
        state.apply_line(client_line("2026/12/29 12:00:00", ": Exile (Deadeye) is now level 42"))
        state.apply_line(
            client_line(
                "2026/12/29 12:05:00",
                "#Sender: Wrong (Monk) is now level 99",
            )
        )
        self.assertEqual(state.character["username"], "Exile")
        self.assertEqual(state.character["level"], "42")

        chat_only = tracker()
        chat_only.apply_line(
            client_line(
                "2026/12/29 12:05:00",
                "#Sender: Wrong (Monk) is now level 99",
            )
        )
        self.assertIsNone(chat_only.character)

    def test_h1_chat_cannot_trigger_gameplay_events(self) -> None:
        state = tracker()
        state.apply_line(
            client_line(
                "2026/12/29 12:01:00",
                '#Sender: Generating level 2 area "G1_2" with seed 99',
            )
        )
        state.apply_line(
            client_line(
                "2026/12/29 12:03:01",
                "#Sender: [SCENE] Set Source [(unknown)]",
            )
        )
        self.assertIsNone(state.location)
        self.assertEqual(state.gameplay_state, GameplayState.UNKNOWN)

    def test_h2_split_records_are_held_until_newline(self) -> None:
        first, remainder = split_complete_records(
            b"2026/12/29 12:03:01 31285459 3ef23181 [INFO Client 308] [SCENE] Set Source [(unk"
        )
        self.assertEqual(first, [])
        self.assertTrue(remainder)
        second, remainder = split_complete_records(remainder + b"nown)]\n")
        self.assertEqual(len(second), 1)
        self.assertEqual(remainder, b"")
        self.assertIn("[(unknown)]", second[0])

    def test_h2_split_menu_and_level_digits_on_monitor(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        log_path.write_text(
            opening_line("2026/12/29 11:59:00")
            + client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            )
            + client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42"),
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
        self.assertTrue(wait_until(lambda: store.snapshot().character is not None))

        menu = client_line("2026/12/29 12:03:01", "[SCENE] Set Source [(unknown)]")
        with log_path.open("ab") as handle:
            handle.write(menu[:40].encode("utf-8"))
            handle.flush()
        time.sleep(0.12)
        self.assertEqual(store.snapshot().character["username"], "Exile")

        with log_path.open("ab") as handle:
            handle.write(menu[40:].encode("utf-8"))
            handle.flush()
        self.assertTrue(wait_until(lambda: store.snapshot().character is None))
        self.assertEqual(store.snapshot().gameplay_state, GameplayState.MENU)

        process.running = False
        thread.join(2.0)

        store = GameStateStore()
        stop_event = threading.Event()
        log_path.write_text(
            opening_line("2026/12/29 11:59:00")
            + client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:01:02",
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
        self.assertTrue(wait_until(lambda: store.snapshot().game_running))
        self.assertTrue(
            wait_until(lambda: store.snapshot().gameplay_state == GameplayState.IN_GAME)
        )
        level = client_line("2026/12/29 12:03:00", ": Exile (Deadeye) is now level 42")
        split_at = level.index("42") + 1
        with log_path.open("ab") as handle:
            handle.write(level[:split_at].encode("utf-8"))
            handle.flush()
        time.sleep(0.12)
        self.assertIsNone(store.snapshot().character)
        with log_path.open("ab") as handle:
            handle.write(level[split_at:].encode("utf-8"))
            handle.flush()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        process.running = False
        thread.join(2.0)

    def test_h2_incomplete_utf8_is_buffered(self) -> None:
        prefix = "2026/12/29 12:04:02 31285459 3ef23181 [INFO Client 308] [LOADING SCREEN] (Clearfell".encode(
            "utf-8"
        )
        euro = "€".encode("utf-8")
        lines, remainder = split_complete_records(prefix + b" " + euro[:1])
        self.assertEqual(lines, [])
        self.assertTrue(remainder.endswith(euro[:1]))
        lines, remainder = split_complete_records(
            remainder + euro[1:] + b" Encampment) Duration = 1.0 seconds\n"
        )
        self.assertEqual(len(lines), 1)
        self.assertEqual(remainder, b"")
        self.assertIn("Clearfell € Encampment", lines[0])

    def test_m1_rejects_untrusted_openings_and_same_second_identity(self) -> None:
        created_at = datetime(2026, 12, 29, 12, 0, 0).timestamp() + 0.7
        lines = [
            "***** LOG FILE OPENING *****\n",
            client_line("2026/12/28 18:00:00", ": OldExile (Witch) is now level 70"),
            client_line("2026/12/29 12:01:00", 'Generating level 2 area "G1_2" with seed 99', level="DEBUG"),
            client_line("2026/12/29 12:01:02", "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds"),
            client_line("2026/12/29 12:01:03", ": Exile (Deadeye) is now level 42"),
        ]
        current = current_session_lines(lines, created_at)
        self.assertNotIn(lines[1], current)
        state = tracker(created_at=created_at)
        for line in current:
            state.apply_line(line)
        self.assertEqual(state.character["username"], "Exile")

        same_second = [
            client_line("2026/12/29 12:00:00", ": OldExile (Witch) is now level 70"),
        ]
        state = tracker(created_at=created_at)
        for line in current_session_lines(same_second, created_at):
            state.apply_line(line)
        self.assertIsNone(state.character)

    def test_m1_historical_append_after_attachment_is_ignored(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 12, 0, 0).timestamp()
        log_path.write_text(
            opening_line("2026/12/29 12:00:00")
            + client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:01:02",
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
        self.assertTrue(
            wait_until(lambda: store.snapshot().gameplay_state == GameplayState.IN_GAME)
        )
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(client_line("2026/12/28 18:00:00", ": OldExile (Witch) is now level 70"))
            handle.flush()
        time.sleep(0.15)
        self.assertIsNone(store.snapshot().character)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42"))
            handle.flush()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("username") == "Exile"))
        process.running = False
        thread.join(2.0)

    def test_m2_rotation_truncation_and_invalid_utf8(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_bytes(b"historical \xff line\n" + opening_line("2026/12/29 12:00:00").encode())
        tailer = LogTailer(log_path)
        self.addCleanup(tailer.close)
        tailer.open()
        lines, discontinuity = tailer.read_records()
        self.assertFalse(discontinuity)
        self.assertTrue(any("LOG FILE OPENING" in line for line in lines))

        log_path.write_text(
            opening_line("2026/12/29 12:00:00")
            + client_line("2026/12/29 12:03:01", "[SCENE] Set Source [(unknown)]"),
            encoding="utf-8",
        )
        lines, discontinuity = tailer.read_records()
        self.assertTrue(discontinuity)
        self.assertTrue(any("[(unknown)]" in line for line in lines))

        replacement = Path(tempdir.name) / "Client.rotated.txt"
        replacement.write_text(
            opening_line("2026/12/29 12:10:00")
            + client_line(
                "2026/12/29 12:10:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            ),
            encoding="utf-8",
        )
        os.replace(replacement, log_path)
        lines, discontinuity = tailer.read_records()
        self.assertTrue(discontinuity)
        self.assertTrue(any("Clearfell Encampment" in line for line in lines))

        before = log_path.read_text(encoding="utf-8")
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(client_line("2026/12/29 12:10:03", "[SCENE] Set Source [(unknown)]"))
        lines, discontinuity = tailer.read_records()
        self.assertFalse(discontinuity)
        self.assertTrue(any("[(unknown)]" in line for line in lines))
        self.assertGreater(len(log_path.read_text(encoding="utf-8")), len(before))

    def test_m2_monitor_recovers_after_truncation_and_rotation(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        log_path.write_text(
            opening_line("2026/12/29 11:59:00")
            + client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            )
            + client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42"),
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
        self.assertTrue(wait_until(lambda: store.snapshot().character is not None))
        session_id = store.snapshot().session_id
        session_start = store.snapshot().session_start

        log_path.write_text(
            opening_line("2026/12/29 12:03:00")
            + client_line("2026/12/29 12:03:01", "[SCENE] Set Source [(unknown)]"),
            encoding="utf-8",
        )
        self.assertTrue(
            wait_until(
                lambda: store.snapshot().gameplay_state == GameplayState.MENU
                and store.snapshot().character is None
            )
        )
        self.assertEqual(store.snapshot().session_id, session_id)
        self.assertEqual(store.snapshot().session_start, session_start)

        replacement = Path(tempdir.name) / "Client.rotated.txt"
        replacement.write_text(
            opening_line("2026/12/29 12:10:00")
            + client_line(
                "2026/12/29 12:10:01",
                'Generating level 15 area "G1_town" with seed 1',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:10:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            ),
            encoding="utf-8",
        )
        os.replace(replacement, log_path)
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self.assertIsNone(store.snapshot().character)
        self.assertEqual(store.snapshot().session_start, session_start)
        process.running = False
        thread.join(2.0)

    def test_h2_incomplete_record_at_attachment_is_held(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        complete = (
            opening_line("2026/12/29 11:59:00")
            + client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
            + client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            )
        )
        partial = client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42")
        log_path.write_bytes(complete.encode("utf-8") + partial[:20].encode("utf-8"))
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
        self.assertIsNone(store.snapshot().character)
        with log_path.open("ab") as handle:
            handle.write(partial[20:].encode("utf-8"))
            handle.flush()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        process.running = False
        thread.join(2.0)

    def test_loading_without_generate_does_not_reuse_previous_level(self) -> None:
        state = tracker()
        state.apply_line(
            client_line(
                "2026/12/29 12:01:00",
                'Generating level 2 area "G1_2" with seed 99',
                level="DEBUG",
            )
        )
        state.apply_line(
            client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (Clearfell) Duration = 0.8 seconds",
            )
        )
        state.apply_line(
            client_line(
                "2026/12/29 12:04:02",
                "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
            )
        )
        self.assertEqual(state.location["location_name"], "Clearfell Encampment")
        self.assertNotIn("location_level", state.location)
        activity = build_activity(
            GameStateStore().start_session(
                1,
                location=state.location,
                gameplay_state=state.gameplay_state,
            )
        )
        self.assertEqual(activity["state"], "In: Clearfell Encampment")

    def test_h3_persistent_update_and_clear_failures_back_off(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        stop_event = threading.Event()

        def failing_factory():
            connection = hub.factory()

            def update(**activity):
                raise ConnectionError("persistent update failure")

            connection.update = update  # type: ignore[method-assign]
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.08,
            refresh_interval=0.2,
            min_publish_interval=0.0,
            connection_factory=failing_factory,
        )
        worker.start()
        store.start_session(1, sample_character())
        self.assertTrue(wait_until(lambda: hub.connect_attempts >= 2, timeout=1.0))
        started = time.monotonic()
        self.assertTrue(wait_until(lambda: hub.connect_attempts >= 3, timeout=1.0))
        self.assertGreaterEqual(time.monotonic() - started, 0.05)
        update_connections = hub.connect_attempts
        self.assertLessEqual(update_connections, 6)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

        store = GameStateStore()
        hub = FakeDiscordHub()
        stop_event = threading.Event()

        def failing_clear_factory():
            connection = hub.factory()

            def clear():
                raise ConnectionError("persistent clear failure")

            connection.clear = clear  # type: ignore[method-assign]
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.08,
            refresh_interval=0.2,
            min_publish_interval=0.0,
            connection_factory=failing_clear_factory,
        )
        worker.start()
        self.assertTrue(wait_until(lambda: hub.connect_attempts >= 2, timeout=1.0))
        started = time.monotonic()
        self.assertTrue(wait_until(lambda: hub.connect_attempts >= 3, timeout=1.0))
        self.assertGreaterEqual(time.monotonic() - started, 0.05)
        self.assertLessEqual(hub.connect_attempts, 6)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=1.0))

    def test_m3_signal_handler_does_not_deadlock_event_lock(self) -> None:
        script = r"""
import threading, time, os, signal, sys
sys.path.insert(0, %r)
from main import install_signal_handlers, shutdown_requested
stop = threading.Event()
install_signal_handlers(stop)
held = threading.Event()
release = threading.Event()

def holder():
    cond = stop._cond
    cond.acquire()
    held.set()
    release.wait(2.0)
    cond.release()

thread = threading.Thread(target=holder)
thread.start()
held.wait(1.0)
os.kill(os.getpid(), signal.SIGTERM)
deadline = time.time() + 1.0
while time.time() < deadline:
    if shutdown_requested(stop):
        release.set()
        thread.join(1.0)
        sys.exit(0)
    time.sleep(0.01)
release.set()
sys.exit(2)
""" % str(Path(__file__).resolve().parents[1])
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=str(Path(__file__).resolve().parents[1]),
            capture_output=True,
            text=True,
            timeout=3,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_m4_shutdown_during_connect_does_not_publish(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        entered = threading.Event()
        release = threading.Event()

        class HoldingConnection:
            def connect(self) -> None:
                entered.set()
                release.wait(2.0)

            def update(self, **activity) -> None:
                hub.published.append(dict(activity))

            def clear(self) -> None:
                return None

            def close(self) -> None:
                release.set()

        stop_event = threading.Event()
        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            connection_factory=HoldingConnection,
        )
        worker.start()
        store.start_session(5, sample_character())
        self.assertTrue(entered.wait(1.0))
        stop_event.set()
        release.set()
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertEqual(hub.published, [])

    def test_m4_slow_ipc_shutdown_waits_for_cleanup(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        hub.update_delay = 0.25
        hub.clear_delay = 0.25
        stop_event = threading.Event()
        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            shutdown_timeout=2.0,
            connection_factory=hub.factory,
        )
        worker.start()
        store.start_session(6, sample_character())
        self.assertTrue(wait_until(lambda: len(hub.published) >= 1, timeout=2.0))
        published_at_stop = len(hub.published)
        clear_before_stop = hub.clear_count
        stop_event.set()
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertFalse(worker._thread.is_alive())
        self.assertEqual(len(hub.published), published_at_stop)
        self.assertEqual(hub.clear_count, clear_before_stop + 1)

    def test_m4_shutdown_during_active_publication_does_not_republish(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        stop_event = threading.Event()
        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=hub.factory,
        )
        entered = threading.Event()

        def wrapping_factory():
            connection = hub.factory()
            original = connection.update

            def update(**activity):
                entered.set()
                return original(**activity)

            connection.update = update  # type: ignore[method-assign]
            return connection

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=wrapping_factory,
        )
        hub.hang_update = True
        worker.start()
        store.start_session(7, sample_character())
        self.assertTrue(entered.wait(1.0))
        published_at_entry = len(hub.published)
        stop_event.set()
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertEqual(len(hub.published), published_at_entry + 1)
        self.assertFalse(worker._thread.is_alive())

    def test_m5_fragmented_handshake_and_exact_reads(self) -> None:
        payload = json.dumps({"cmd": "DISPATCH", "evt": "READY"}).encode("utf-8")
        frame = struct.pack("<ii", 1, len(payload)) + payload
        reader = FakeReader([frame[:4], frame[4:8], frame[8:12], frame[12:]])

        async def read():
            return await read_ipc_frame(reader, timeout=0.5)

        loop = asyncio.new_event_loop()
        try:
            result = loop.run_until_complete(read())
        finally:
            loop.close()
        self.assertEqual(result["evt"], "READY")

        reader = FakeReader([b"ab", b"cd"])
        loop = asyncio.new_event_loop()
        try:
            data = loop.run_until_complete(read_exactly(reader, 4, 0.5))
        finally:
            loop.close()
        self.assertEqual(data, b"abcd")

    def test_l1_identical_formatted_activity_is_not_republished_immediately(self) -> None:
        store = GameStateStore()
        hub = FakeDiscordHub()
        stop_event = threading.Event()
        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=hub.factory,
        )
        worker.start()
        store.start_session(
            9,
            sample_character(),
            location={"location_name": "Clearfell", "location_level": "2"},
            gameplay_state=GameplayState.IN_GAME,
        )
        self.assertTrue(wait_until(lambda: len(hub.published) >= 1))
        published = len(hub.published)
        store.apply_gameplay(
            character=sample_character(),
            location={"location_name": "Clearfell", "location_level": "2"},
            gameplay_state=GameplayState.LOADING_AREA,
            loading_duration=1.25,
        )
        time.sleep(0.15)
        self.assertEqual(len(hub.published), published)
        stop_event.set()
        worker.stop(timeout=1.0)

    def test_l2_initial_snapshot_is_atomic(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        log_path.write_text(
            opening_line("2026/12/29 11:59:00")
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
        first = {}
        original_start = store.start_session

        def tracking_start(session_start, character=None, **kwargs):
            state = original_start(session_start, character, **kwargs)
            first["snapshot"] = store.snapshot()
            return state

        store.start_session = tracking_start  # type: ignore[method-assign]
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
        self.assertTrue(wait_until(lambda: "snapshot" in first))
        snapshot = first["snapshot"]
        self.assertTrue(snapshot.game_running)
        self.assertEqual(snapshot.location["location_name"], "Clearfell Encampment")
        activity = build_activity(snapshot)
        self.assertEqual(activity["details"], FALLBACK_DETAILS)
        self.assertEqual(activity["state"], "In: Clearfell Encampment (Lvl 15)")
        process.running = False
        stop_event.set()
        thread.join(2.0)

    def test_m4_locations_download_uses_explicit_timeout(self) -> None:
        import urllib.request
        from unittest import mock

        captured = {}

        def fake_urlopen(url, timeout=None):
            captured["timeout"] = timeout
            raise TimeoutError("stalled locations download")

        with mock.patch("main.resource_dir") as resource_dir, mock.patch(
            "main.PROJECT_DIR", Path(tempfile.mkdtemp())
        ), mock.patch.object(urllib.request, "urlopen", fake_urlopen):
            missing = Path(tempfile.mkdtemp()) / "missing-locations.json"
            resource_dir.return_value = missing.parent
            # Ensure neither cache path exists.
            result = load_locations()
        self.assertEqual(result, {})
        self.assertEqual(captured.get("timeout"), 10.0)

    def test_l3_zombie_process_is_not_running(self) -> None:
        pid = os.fork()
        if pid == 0:
            os._exit(0)  # noqa: PLW1510 - intentional zombie until parent reaps
        try:
            self.assertTrue(wait_until(lambda: psutil.Process(pid).status() == psutil.STATUS_ZOMBIE))
            self.assertFalse(process_is_running(psutil.Process(pid)))
        finally:
            os.waitpid(pid, 0)


class FragmentedPresence:
    def __init__(self, client_id, **kwargs) -> None:
        self.client_id = client_id
        handshake = json.dumps({"cmd": "DISPATCH", "evt": "READY", "data": {}}).encode("utf-8")
        handshake_frame = struct.pack("<ii", 1, len(handshake)) + handshake
        self.sock_reader = FakeReader([handshake_frame[:3], handshake_frame[3:]])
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
        reply = json.dumps(
            {"cmd": "SET_ACTIVITY", "evt": None, "nonce": nonce, "data": {}}
        ).encode("utf-8")
        frame = struct.pack("<ii", 1, len(reply)) + reply
        self.sock_reader.chunks.extend([frame[:5], frame[5:]])


class FragmentedHandshakeTests(unittest.TestCase):
    def test_pypresence_connection_accepts_fragmented_handshake(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        connection = PypresenceConnection(
            "1315800372207419504",
            loop=loop,
            timeout=0.5,
            presence_factory=FragmentedPresence,
            ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
        )
        try:
            connection.connect()
            self.assertIsNotNone(connection.rpc)
            connection.update(details="Path of Exile 2", state="In game", start=1)
            connection.clear()
            self.assertEqual(len(connection.rpc.writes), 3)
            self.assertEqual(connection.rpc.sock_reader.chunks, [])
        finally:
            connection.close()
            loop.close()


if __name__ == "__main__":
    unittest.main()
