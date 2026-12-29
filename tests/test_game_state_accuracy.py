import tempfile
import threading
import unittest
from datetime import datetime
from pathlib import Path

from game_state import FALLBACK_DETAILS, GameState, GameStateStore, GameplayState, build_activity
from gameplay import GameplayTracker, current_session_lines
from main import GameMonitor, GameSession, determine_location, find_last_level_up, regex_level
from tests.fakes import FakeProcess, client_line, opening_line, wait_until


LOCATIONS = {
    "G1_2": "Clearfell",
    "G1_town": "Clearfell Encampment",
    "G1_3": "Mud Burrow",
}


def tracker() -> GameplayTracker:
    return GameplayTracker(
        LOCATIONS,
        parse_level_up=lambda line: find_last_level_up(line, regex_level),
        resolve_location=determine_location,
    )


def apply_all(state: GameplayTracker, lines: list[str]) -> GameplayTracker:
    for line in lines:
        state.apply_line(line)
    return state


LEVEL_UP = client_line("2026/12/29 12:00:00", ": Exile (Deadeye) is now level 42")
OTHER_LEVEL_UP = client_line("2026/12/29 12:40:00", ": OtherChar (Monk) is now level 8")
HISTORICAL_LEVEL_UP = client_line("2026/12/28 18:00:00", ": OldExile (Witch) is now level 70")
GENERATE_CLEARFELL = client_line(
    "2026/12/29 12:01:00",
    'Generating level 2 area "G1_2" with seed 99',
    level="DEBUG",
)
SCENE_NULL = client_line("2026/12/29 12:01:01", "[SCENE] Set Source [(null)]")
SCENE_CLEARFELL = client_line("2026/12/29 12:01:01", "[SCENE] Set Source [Clearfell]")
LOAD_CLEARFELL = client_line(
    "2026/12/29 12:01:02",
    "[LOADING SCREEN] (Clearfell) Duration = 0.877369 seconds",
)
WORLD_MAP = client_line("2026/12/29 12:02:00", "[SCENE] Set Source [Act 1]")
LOGIN = client_line(
    "2026/12/29 12:03:00",
    "Async connecting to fra.login.pathofexile2.com:21267",
)
LOGIN_OK = client_line(
    "2026/12/29 12:03:00",
    "Connected to fra.login.pathofexile2.com in 9ms.",
)
SCENE_UNKNOWN = client_line("2026/12/29 12:03:01", "[SCENE] Set Source [(unknown)]")
GENERATE_TOWN = client_line(
    "2026/12/29 12:04:00",
    'Generating level 15 area "G1_town" with seed 1',
    level="DEBUG",
)
LOAD_TOWN = client_line(
    "2026/12/29 12:04:02",
    "[LOADING SCREEN] (Clearfell Encampment) Duration = 1.09899 seconds",
)
BUILD_PLANNER = client_line(
    "2026/12/29 12:04:00",
    "[BuildPlanner] Successfully loaded build "
    "'file:C:/users/steamuser/Documents/My Games/Path of Exile 2/BuildPlanner/"
    "Resurrect Ice shot Chayula.build'",
    level="DEBUG",
)
GENERATE_BURROW = client_line(
    "2026/12/29 12:05:00",
    'Generating level 3 area "G1_3" with seed 7',
    level="DEBUG",
)
LOAD_BURROW_REAL_NAME = client_line(
    "2026/12/29 12:05:01",
    "[LOADING SCREEN] (Mud Burrow Depths) Duration = 1.25 seconds",
)
OPENING = opening_line("2026/12/29 11:59:00")


class GameStateAccuracyTests(unittest.TestCase):
    def test_new_session_ignores_historical_level_up_entries(self) -> None:
        session_start = datetime(2026, 12, 29, 12, 0, 0).timestamp()
        lines = [HISTORICAL_LEVEL_UP, GENERATE_CLEARFELL, LOAD_CLEARFELL]
        current = current_session_lines(lines, session_start)
        state = apply_all(tracker(), current)

        self.assertNotIn(HISTORICAL_LEVEL_UP, current)
        self.assertEqual(current, [GENERATE_CLEARFELL, LOAD_CLEARFELL])
        self.assertIsNone(state.character)
        self.assertEqual(state.location["location_name"], "Clearfell")

    def test_world_map_does_not_change_location(self) -> None:
        state = apply_all(
            tracker(),
            [GENERATE_CLEARFELL, SCENE_NULL, SCENE_CLEARFELL, LOAD_CLEARFELL, WORLD_MAP],
        )
        self.assertEqual(state.gameplay_state, GameplayState.IN_GAME)
        self.assertEqual(state.location["location_name"], "Clearfell")
        self.assertEqual(state.location["location_level"], "2")

    def test_normal_area_transition(self) -> None:
        state = apply_all(
            tracker(),
            [
                GENERATE_CLEARFELL,
                LOAD_CLEARFELL,
                GENERATE_BURROW,
            ],
        )
        self.assertEqual(state.gameplay_state, GameplayState.LOADING_AREA)
        self.assertEqual(state.location["location_name"], "Mud Burrow")
        self.assertEqual(state.location["location_level"], "3")

        state.apply_line(LOAD_BURROW_REAL_NAME)
        self.assertEqual(state.gameplay_state, GameplayState.IN_GAME)
        self.assertEqual(state.location["location_name"], "Mud Burrow Depths")
        self.assertEqual(state.location["location_level"], "3")
        self.assertAlmostEqual(state.loading_duration, 1.25)

    def test_area_name_extracted_from_loading_screen(self) -> None:
        state = tracker()
        state.apply_line(GENERATE_CLEARFELL)
        self.assertEqual(state.location["location_name"], "Clearfell")
        state.apply_line(
            client_line(
                "2026/12/29 12:01:02",
                "[LOADING SCREEN] (The Real Clearfell) Duration = 0.5 seconds",
            )
        )
        self.assertEqual(state.location["location_name"], "The Real Clearfell")

    def test_return_to_character_selection_invalidates_identity(self) -> None:
        state = apply_all(
            tracker(),
            [LEVEL_UP, GENERATE_CLEARFELL, LOAD_CLEARFELL, LOGIN, LOGIN_OK, SCENE_NULL, SCENE_UNKNOWN],
        )
        self.assertEqual(state.gameplay_state, GameplayState.MENU)
        self.assertIsNone(state.character)
        self.assertIsNone(state.location)

    def test_switch_character_without_new_level_up(self) -> None:
        state = apply_all(
            tracker(),
            [
                LEVEL_UP,
                GENERATE_CLEARFELL,
                LOAD_CLEARFELL,
                LOGIN,
                SCENE_NULL,
                SCENE_UNKNOWN,
                BUILD_PLANNER,
                GENERATE_TOWN,
                LOAD_TOWN,
            ],
        )
        self.assertEqual(state.gameplay_state, GameplayState.IN_GAME)
        self.assertIsNone(state.character)
        self.assertEqual(state.location["location_name"], "Clearfell Encampment")
        activity = build_activity(
            GameState(
                game_running=True,
                session_start=123,
                character=state.character,
                location=state.location,
                gameplay_state=state.gameplay_state,
            )
        )
        self.assertEqual(activity["details"], FALLBACK_DETAILS)

    def test_return_to_main_menu_is_treated_as_menu(self) -> None:
        state = apply_all(
            tracker(),
            [LEVEL_UP, GENERATE_CLEARFELL, LOAD_CLEARFELL, SCENE_NULL, SCENE_UNKNOWN],
        )
        self.assertEqual(state.gameplay_state, GameplayState.MENU)
        self.assertIsNone(state.character)
        self.assertIsNone(state.location)

    def test_character_identity_established_by_new_level_up(self) -> None:
        state = apply_all(
            tracker(),
            [LOGIN, SCENE_UNKNOWN, GENERATE_TOWN, LOAD_TOWN, OTHER_LEVEL_UP],
        )
        self.assertEqual(state.character["username"], "OtherChar")
        self.assertEqual(state.character["base_class"], "Monk")
        self.assertEqual(state.character["level"], "8")
        self.assertEqual(state.gameplay_state, GameplayState.IN_GAME)

    def test_character_identity_preserved_during_area_transition(self) -> None:
        state = apply_all(
            tracker(),
            [
                GENERATE_CLEARFELL,
                LOAD_CLEARFELL,
                LEVEL_UP,
                GENERATE_BURROW,
                SCENE_NULL,
                client_line("2026/12/29 12:05:00", "[SCENE] Set Source [Mud Burrow]"),
                LOAD_BURROW_REAL_NAME,
            ],
        )
        self.assertEqual(state.character["username"], "Exile")
        self.assertEqual(state.location["location_name"], "Mud Burrow Depths")
        self.assertEqual(state.gameplay_state, GameplayState.IN_GAME)

    def test_missing_or_incomplete_log_events_do_not_raise(self) -> None:
        state = tracker()
        for line in [
            "",
            "not a log line",
            "2026/12/29 12:00:00 incomplete",
            "[LOADING SCREEN] missing duration",
            'Generating level area "G1_2"',
            "[SCENE] Set Source",
            BUILD_PLANNER,
        ]:
            state.apply_line(line)
        self.assertEqual(state.gameplay_state, GameplayState.UNKNOWN)
        self.assertIsNone(state.character)
        self.assertIsNone(state.location)

    def test_build_planner_filenames_are_not_character_identity(self) -> None:
        state = apply_all(tracker(), [BUILD_PLANNER, GENERATE_TOWN, LOAD_TOWN])
        self.assertIsNone(state.character)
        self.assertEqual(state.location["location_name"], "Clearfell Encampment")

    def test_monitor_preserves_session_timestamp_across_gameplay_changes(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text("", encoding="utf-8")
        process = FakeProcess(created_at=1_700_000_000.0)
        session = GameSession(process=process, log_path=log_path, started_at=1_700_000_000)
        monitor = GameMonitor(
            store,
            stop_event,
            locations=LOCATIONS,
            poll_interval=0.05,
        )
        thread = threading.Thread(
            target=lambda: monitor.monitor_session(session),
            daemon=True,
        )
        thread.start()
        self.assertTrue(wait_until(lambda: store.snapshot().game_running))
        self.assertEqual(store.snapshot().session_start, 1_700_000_000)
        self.assertIsNone(store.snapshot().character)

        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(LEVEL_UP)
            handle.write(GENERATE_CLEARFELL)
            handle.write(LOAD_CLEARFELL)
            handle.write(WORLD_MAP)
            handle.write(LOGIN)
            handle.write(SCENE_UNKNOWN)
            handle.flush()

        self.assertTrue(
            wait_until(lambda: store.snapshot().gameplay_state == GameplayState.MENU)
        )
        snapshot = store.snapshot()
        self.assertEqual(snapshot.session_start, 1_700_000_000)
        self.assertIsNone(snapshot.character)
        process.running = False
        thread.join(2.0)
        self.assertFalse(thread.is_alive())

    def test_monitor_does_not_use_historical_level_up_on_attach(self) -> None:
        store = GameStateStore()
        stop_event = threading.Event()
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        log_path = Path(tempdir.name) / "Client.txt"
        log_path.write_text(HISTORICAL_LEVEL_UP, encoding="utf-8")
        created_at = datetime(2026, 12, 29, 11, 0, 0).timestamp()
        process = FakeProcess(created_at=created_at)
        session = GameSession(
            process=process,
            log_path=log_path,
            started_at=int(created_at),
            created_at=created_at,
        )
        monitor = GameMonitor(store, stop_event, locations=LOCATIONS, poll_interval=0.05)
        thread = threading.Thread(
            target=lambda: monitor.monitor_session(session),
            daemon=True,
        )
        thread.start()
        self.assertTrue(wait_until(lambda: store.snapshot().game_running))
        snapshot = store.snapshot()
        self.assertIsNone(snapshot.character)
        self.assertEqual(snapshot.session_start, int(created_at))
        process.running = False
        thread.join(2.0)


if __name__ == "__main__":
    unittest.main()
