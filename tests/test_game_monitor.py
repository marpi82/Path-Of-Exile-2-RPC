import tempfile
import threading
import unittest
from pathlib import Path

from game_state import GameStateStore
from main import GameMonitor, GameSession
from tests.fakes import FakeProcess, client_line, opening_line, wait_until


LEVEL_LINE = client_line("2026/12/29 12:00:00", ": Exile (Deadeye) is now level 42")
AREA_LINE = client_line(
    "2026/12/29 12:01:00",
    'Generating level 2 area "G1_2" with seed 99',
    level="DEBUG",
)
OPENING_LINE = opening_line("2026/12/29 11:59:59")


class GameMonitorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = GameStateStore()
        self.stop_event = threading.Event()
        self.tempdir = tempfile.TemporaryDirectory()
        self.log_path = Path(self.tempdir.name) / "Client.txt"
        self.log_path.write_text(
            OPENING_LINE + AREA_LINE + LEVEL_LINE,
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.stop_event.set()
        self.tempdir.cleanup()

    def test_monitor_records_state_without_discord(self) -> None:
        process = FakeProcess(created_at=1234.9)
        session = GameSession(process=process, log_path=self.log_path, started_at=1234)
        sessions = [session]

        def waiter():
            if sessions:
                return sessions.pop(0)
            self.stop_event.wait(0.05)
            return None

        monitor = GameMonitor(
            self.store,
            self.stop_event,
            locations={"G1_2": "Clearfell", "G1_town": "Clearfell Encampment"},
            poll_interval=0.05,
            detect_interval=0.05,
            session_waiter=waiter,
        )
        thread = threading.Thread(target=monitor.run, daemon=True)
        thread.start()

        self.assertTrue(wait_until(lambda: self.store.snapshot().game_running))
        snapshot = self.store.snapshot()
        self.assertEqual(snapshot.session_start, 1234)
        self.assertEqual(snapshot.character["username"], "Exile")
        self.assertEqual(snapshot.location["location_name"], "Clearfell")

        with self.log_path.open("a", encoding="utf-8") as handle:
            handle.write(
                client_line(
                    "2026/12/29 12:04:00",
                    'Generating level 15 area "G1_town" with seed 1',
                    level="DEBUG",
                )
            )
            handle.write(
                client_line(
                    "2026/12/29 12:04:02",
                    "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.0 seconds",
                )
            )
            handle.flush()

        self.assertTrue(
            wait_until(
                lambda: (self.store.snapshot().location or {}).get("location_name")
                == "Clearfell Encampment"
            )
        )

        process.running = False
        self.assertTrue(wait_until(lambda: not self.store.snapshot().game_running))
        self.stop_event.set()
        thread.join(2.0)
        self.assertFalse(thread.is_alive())

    def test_subsequent_session_receives_new_timestamp(self) -> None:
        first = FakeProcess(pid=1, created_at=1000)
        second = FakeProcess(pid=2, created_at=2000)
        sessions = [
            GameSession(process=first, log_path=self.log_path, started_at=1000),
            GameSession(process=second, log_path=self.log_path, started_at=2000),
        ]
        seen_starts = []

        def waiter():
            if sessions:
                return sessions.pop(0)
            self.stop_event.set()
            return None

        original_start = self.store.start_session

        def tracking_start(session_start, character=None, **kwargs):
            state = original_start(session_start, character, **kwargs)
            seen_starts.append(state.session_start)
            return state

        self.store.start_session = tracking_start  # type: ignore[method-assign]

        monitor = GameMonitor(
            self.store,
            self.stop_event,
            locations={},
            poll_interval=0.05,
            detect_interval=0.05,
            session_waiter=waiter,
        )
        thread = threading.Thread(target=lambda: monitor.run(max_sessions=2), daemon=True)
        thread.start()

        self.assertTrue(wait_until(lambda: 1000 in seen_starts))
        first.running = False
        self.assertTrue(wait_until(lambda: 2000 in seen_starts))
        second.running = False
        thread.join(2.0)

        self.assertEqual(seen_starts, [1000, 2000])
        self.assertNotEqual(seen_starts[0], seen_starts[1])
        self.assertFalse(self.store.snapshot().game_running)

    def test_missing_character_information_does_not_raise(self) -> None:
        self.log_path.write_text("no character data here\n", encoding="utf-8")
        process = FakeProcess(created_at=3000)
        session = GameSession(process=process, log_path=self.log_path, started_at=3000)

        def waiter():
            self.stop_event.set()
            return session

        monitor = GameMonitor(
            self.store,
            self.stop_event,
            locations={},
            poll_interval=0.05,
            session_waiter=lambda: session,
        )

        thread = threading.Thread(
            target=lambda: monitor.monitor_session(session),
            daemon=True,
        )
        thread.start()
        self.assertTrue(wait_until(lambda: self.store.snapshot().game_running))
        snapshot = self.store.snapshot()
        self.assertIsNone(snapshot.character)
        self.assertEqual(snapshot.session_start, 3000)
        process.running = False
        thread.join(2.0)
        self.assertFalse(thread.is_alive())


if __name__ == "__main__":
    unittest.main()
