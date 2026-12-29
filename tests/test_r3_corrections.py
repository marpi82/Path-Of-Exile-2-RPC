"""Regression tests for identity boundaries and shutdown publication races."""

from __future__ import annotations

import os
import tempfile
import threading
import unittest
from datetime import datetime
from pathlib import Path

from game_state import GameStateStore, GameplayState
import gameplay
from gameplay import GameplayTracker
from main import GameMonitor, GameSession, find_last_level_up, regex_level
from rpc_worker import RpcWorker
from tests.fakes import FakeProcess, client_line, opening_line, sample_character, wait_until
from tests.test_game_state_accuracy import (
    GENERATE_BURROW,
    GENERATE_CLEARFELL,
    GENERATE_TOWN,
    LOAD_BURROW_REAL_NAME,
    LOAD_CLEARFELL,
    LOAD_TOWN,
    OPENING,
    SCENE_UNKNOWN,
)


LOCATIONS = {"G1_2": "Clearfell", "G1_town": "Clearfell Encampment"}
LEVEL_1202 = client_line("2026/12/29 12:02:00", ": Exile (Deadeye) is now level 42")
LEVEL_1206 = client_line("2026/12/29 12:06:00", ": Exile (Deadeye) is now level 43")
CREATED_AT = datetime(2026, 12, 29, 11, 0, 0).timestamp() + 0.7


def tracker(**kwargs) -> GameplayTracker:
    return GameplayTracker(
        LOCATIONS,
        parse_level_up=lambda line: find_last_level_up(line, regex_level),
        resolve_location=lambda area, locations: locations.get(area, area),
        **kwargs,
    )


class R3CorrectionTests(unittest.TestCase):
    def _start_monitor(self, log_path: Path, created_at: float = CREATED_AT):
        store = GameStateStore()
        stop_event = threading.Event()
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
        self.addCleanup(lambda: thread.join(2.0))
        return store, process, session

    def _attach_then_menu(self, log_path: Path):
        log_path.write_text(
            OPENING + GENERATE_CLEARFELL + LOAD_CLEARFELL + LEVEL_1202,
            encoding="utf-8",
        )
        store, process, session = self._start_monitor(log_path)
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "42"))
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(SCENE_UNKNOWN)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: store.snapshot().gameplay_state == GameplayState.MENU
                and store.snapshot().character is None
            )
        )
        return store, process, session

    def _recover_empty_then_town(self, store: GameStateStore, log_path: Path, payload: str) -> None:
        self.assertTrue(
            wait_until(lambda: store.snapshot().gameplay_state == GameplayState.UNKNOWN)
        )
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )

    def test_m1_truncate_recovery_does_not_restore_historical_identity(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        store, process, session = self._attach_then_menu(log_path)
        session_id = store.snapshot().session_id
        session_start = store.snapshot().session_start
        log_path.write_text("", encoding="utf-8")
        self._recover_empty_then_town(store, log_path, GENERATE_TOWN + LOAD_TOWN)
        self.assertIsNone(store.snapshot().character)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(LEVEL_1202 + GENERATE_BURROW + LOAD_BURROW_REAL_NAME)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Mud Burrow Depths"
            )
        )
        self.assertIsNone(store.snapshot().character)
        self.assertEqual(store.snapshot().session_id, session_id)
        self.assertEqual(store.snapshot().session_start, session_start)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(LEVEL_1206)
            handle.flush()
        self.assertTrue(wait_until(lambda: (store.snapshot().character or {}).get("level") == "43"))
        process.running = False

    def test_m1_replace_recovery_does_not_restore_historical_identity(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        store, process, _session = self._attach_then_menu(log_path)
        replacement = Path(tempdir.name) / "Client.empty.txt"
        replacement.write_text("", encoding="utf-8")
        os.replace(replacement, log_path)
        self._recover_empty_then_town(store, log_path, GENERATE_TOWN + LOAD_TOWN + LEVEL_1202)
        self.assertIsNone(store.snapshot().character)
        process.running = False

    def test_m1_control_without_discontinuity_keeps_identity_unknown(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        store, process, _session = self._attach_then_menu(log_path)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(GENERATE_TOWN + LOAD_TOWN + LEVEL_1202)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self.assertIsNone(store.snapshot().character)
        process.running = False

    def test_m1_older_opening_does_not_rewind_menu_boundary(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        store, process, _session = self._attach_then_menu(log_path)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(OPENING + GENERATE_TOWN + LOAD_TOWN + LEVEL_1202)
            handle.flush()
        self.assertTrue(
            wait_until(
                lambda: (store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )
        self.assertIsNone(store.snapshot().character)
        process.running = False

    def test_m1_older_opening_in_attachment_batch_does_not_prune_menu(self) -> None:
        lines = [
            OPENING,
            GENERATE_CLEARFELL,
            LOAD_CLEARFELL,
            LEVEL_1202,
            SCENE_UNKNOWN,
            OPENING,
            GENERATE_TOWN,
            LOAD_TOWN,
            LEVEL_1202,
        ]
        selected = gameplay.current_session_lines(lines, CREATED_AT)
        self.assertIn(SCENE_UNKNOWN, selected)
        state = tracker(created_at=CREATED_AT)
        for line in selected:
            state.apply_line(line)
        self.assertIsNone(state.character)
        self.assertEqual(state.location["location_name"], "Clearfell Encampment")

    def test_m1_older_opening_does_not_move_identity_epoch_backwards(self) -> None:
        state = tracker(created_at=CREATED_AT)
        for line in [
            OPENING,
            GENERATE_CLEARFELL,
            LOAD_CLEARFELL,
            LEVEL_1202,
            SCENE_UNKNOWN,
        ]:
            state.apply_line(line)
        menu_epoch = state.identity_epoch
        self.assertIsNotNone(menu_epoch)
        state.apply_line(OPENING)
        self.assertEqual(state.identity_epoch, menu_epoch)
        self.assertIsNone(state.character)

    def test_m1_multiple_recovery_cycles_and_new_process_session(self) -> None:
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        store, process, _session = self._attach_then_menu(log_path)
        for _ in range(2):
            log_path.write_text("", encoding="utf-8")
            self._recover_empty_then_town(store, log_path, GENERATE_TOWN + LOAD_TOWN + LEVEL_1202)
            self.assertIsNone(store.snapshot().character)
        process.running = False

        created_new = datetime(2026, 12, 29, 13, 0, 0).timestamp()
        log_path.write_text(
            opening_line("2026/12/29 12:59:00")
            + GENERATE_TOWN
            + LOAD_TOWN
            + client_line("2026/12/29 13:01:00", ": Exile (Deadeye) is now level 44"),
            encoding="utf-8",
        )
        store2, process2, _session2 = self._start_monitor(log_path, created_new)
        self.assertTrue(wait_until(lambda: (store2.snapshot().character or {}).get("level") == "44"))
        process2.running = False

    def test_m1_ambiguous_same_second_after_menu_is_rejected(self) -> None:
        state = tracker(created_at=CREATED_AT)
        for line in [
            OPENING,
            GENERATE_CLEARFELL,
            LOAD_CLEARFELL,
            LEVEL_1202,
            SCENE_UNKNOWN,
            GENERATE_TOWN,
            LOAD_TOWN,
            client_line("2026/12/29 12:03:01", ": Exile (Deadeye) is now level 42"),
        ]:
            state.apply_line(line)
        self.assertIsNone(state.character)

    def test_m4_publication_admission_loses_to_shutdown(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        gate = threading.Event()
        release = threading.Event()
        published = []
        flags = {}

        class RecordingConnection:
            def connect(self) -> None:
                return None

            def update(self, **activity) -> None:
                flags["stop_event"] = stop_event.is_set()
                flags["shutdown_requested"] = worker._shutdown_requested
                published.append(dict(activity))

            def clear(self) -> None:
                published.append({"op": "clear"})

            def close(self) -> None:
                published.append({"op": "close"})

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=RecordingConnection,
        )

        def publication_gate() -> None:
            gate.set()
            release.wait(2.0)

        worker._publication_gate = publication_gate
        worker.start()
        store.start_session(1, sample_character())
        self.assertTrue(gate.wait(2.0))
        self.assertFalse(any("details" in item for item in published))
        stop_result = {}

        def do_stop() -> None:
            stop_result["ok"] = worker.stop(timeout=2.0)

        stopper = threading.Thread(target=do_stop)
        stopper.start()
        self.assertTrue(wait_until(stop_event.is_set, timeout=1.0))
        self.assertTrue(worker._shutdown_requested)
        release.set()
        stopper.join(2.0)
        self.assertTrue(stop_result.get("ok"))
        updates = [item for item in published if "details" in item]
        self.assertEqual(updates, [])
        self.assertNotIn("stop_event", flags)

    def test_m4_admitted_publication_may_finish_before_cleanup(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        entered = threading.Event()
        release = threading.Event()
        published = []

        class InFlightConnection:
            def connect(self) -> None:
                return None

            def update(self, **activity) -> None:
                entered.set()
                release.wait(2.0)
                published.append(dict(activity))

            def clear(self) -> None:
                published.append({"op": "clear"})

            def close(self) -> None:
                published.append({"op": "close"})

        worker = RpcWorker(
            store,
            stop_event=stop_event,
            reconnect_interval=0.05,
            refresh_interval=1.0,
            min_publish_interval=0.0,
            connection_factory=InFlightConnection,
        )
        worker.start()
        store.start_session(2, sample_character())
        self.assertTrue(entered.wait(2.0))
        stop_result = {}

        def do_stop() -> None:
            stop_result["ok"] = worker.stop(timeout=2.0)

        stopper = threading.Thread(target=do_stop)
        stopper.start()
        self.assertTrue(wait_until(stop_event.is_set, timeout=1.0))
        release.set()
        stopper.join(2.0)
        self.assertTrue(any("details" in item for item in published))
        self.assertTrue(stop_result.get("ok"))
        self.assertFalse(worker._thread.is_alive())
        self.assertTrue(any(item.get("op") == "clear" for item in published))

    def test_m4_stop_event_before_admission_blocks_new_publication(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        gate = threading.Event()
        release = threading.Event()
        published = []

        class RecordingConnection:
            def connect(self) -> None:
                return None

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
            connection_factory=RecordingConnection,
        )

        def publication_gate() -> None:
            gate.set()
            release.wait(2.0)

        worker._publication_gate = publication_gate
        worker.start()
        store.start_session(3, sample_character())
        self.assertTrue(gate.wait(2.0))
        stop_event.set()
        release.set()
        self.assertTrue(worker.stop(timeout=2.0))
        self.assertFalse(any("details" in item for item in published))


if __name__ == "__main__":
    unittest.main()
