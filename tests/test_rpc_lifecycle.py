import threading
import time
import unittest

from game_state import FALLBACK_DETAILS, FALLBACK_STATE, GameStateStore, build_activity
from rpc_worker import RpcWorker
from tests.fakes import FakeDiscordHub, sample_character, sample_location, wait_until


class RpcLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = GameStateStore()
        self.hub = FakeDiscordHub()
        self.stop_event = threading.Event()
        self.worker = RpcWorker(
            self.store,
            stop_event=self.stop_event,
            reconnect_interval=0.05,
            refresh_interval=0.2,
            ipc_timeout=0.2,
            min_publish_interval=0.0,
            connection_factory=self.hub.factory,
        )

    def tearDown(self) -> None:
        self.stop_event.set()
        self.worker.stop(timeout=2.0)

    def start_worker(self) -> None:
        self.worker.start()

    def test_discord_unavailable_when_monitor_starts(self) -> None:
        self.hub.available = False
        self.start_worker()
        self.store.start_session(111, sample_character())

        self.assertTrue(wait_until(lambda: self.hub.connect_attempts >= 2))
        snapshot = self.store.snapshot()
        self.assertTrue(snapshot.game_running)
        self.assertEqual(snapshot.session_start, 111)
        self.assertEqual(self.hub.published, [])
        self.assertTrue(self.worker._thread.is_alive())

    def test_discord_becomes_available_during_active_session(self) -> None:
        self.hub.available = False
        self.start_worker()
        self.store.start_session(222, sample_character())
        self.store.update_location(sample_location())
        self.assertTrue(wait_until(lambda: self.hub.connect_attempts >= 1))
        self.assertEqual(self.hub.published, [])

        self.hub.available = True
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        latest = self.hub.published[-1]
        self.assertEqual(latest["start"], 222)
        self.assertIn("Clearfell", latest["state"])
        self.assertIn("Exile", latest["details"])

    def test_connection_failure_during_activity_publication(self) -> None:
        self.start_worker()
        self.store.start_session(333, sample_character())
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))

        self.hub.fail_next_update = True
        self.store.update_location(sample_location(location_name="Mud Burrow"))
        self.assertTrue(wait_until(lambda: self.hub.close_count >= 1))
        self.assertTrue(wait_until(lambda: len(self.hub.connections) >= 2))
        self.assertTrue(
            wait_until(
                lambda: any("Mud Burrow" in item.get("state", "") for item in self.hub.published)
            )
        )

    def test_automatic_reconnect_without_new_log_event(self) -> None:
        self.start_worker()
        self.store.start_session(444, sample_character())
        self.store.update_location(sample_location())
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        published_before = len(self.hub.published)
        revision_before = self.store.snapshot().revision

        self.hub.available = False
        self.hub.fail_next_update = True
        self.assertTrue(wait_until(lambda: self.hub.close_count >= 1, timeout=2.0))

        self.hub.available = True
        self.assertTrue(wait_until(lambda: len(self.hub.published) > published_before))
        self.assertEqual(self.store.snapshot().revision, revision_before)
        self.assertEqual(self.hub.published[-1]["start"], 444)
        self.assertIn("Clearfell", self.hub.published[-1]["state"])

    def test_latest_game_state_restored_after_reconnect(self) -> None:
        self.start_worker()
        self.store.start_session(555, sample_character())
        self.store.update_location(sample_location(location_name="Clearfell"))
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))

        self.hub.available = False
        self.hub.fail_next_update = True
        self.assertTrue(wait_until(lambda: self.hub.close_count >= 1))

        self.store.update_character(sample_character(level="43"))
        self.store.update_location(sample_location(location_name="The Grelwood", location_level="4"))
        self.hub.available = True

        self.assertTrue(
            wait_until(
                lambda: self.hub.published
                and "The Grelwood" in self.hub.published[-1].get("state", "")
                and "Lvl 43" in self.hub.published[-1].get("details", "")
            )
        )
        restored = self.hub.published[-1]
        self.assertNotIn("Clearfell", restored["state"])

    def test_session_timestamp_unchanged_after_reconnect(self) -> None:
        self.start_worker()
        self.store.start_session(1_700_000_123, sample_character())
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        first_start = self.hub.published[-1]["start"]

        self.hub.fail_next_update = True
        self.store.update_location(sample_location())
        self.assertTrue(wait_until(lambda: len(self.hub.connections) >= 2))
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 2))

        starts = {item["start"] for item in self.hub.published}
        self.assertEqual(starts, {1_700_000_123})
        self.assertEqual(first_start, 1_700_000_123)
        self.assertEqual(self.store.snapshot().session_start, 1_700_000_123)

    def test_game_state_changes_while_discord_unavailable(self) -> None:
        self.hub.available = False
        self.start_worker()
        self.store.start_session(666, sample_character())
        self.store.update_location(sample_location(location_name="Ogham Village", location_level="5"))
        self.store.update_character(sample_character(level="50"))

        snapshot = self.store.snapshot()
        self.assertEqual(snapshot.character["level"], "50")
        self.assertEqual(snapshot.location["location_name"], "Ogham Village")
        self.assertEqual(self.hub.published, [])

        self.hub.available = True
        self.assertTrue(
            wait_until(
                lambda: self.hub.published
                and "Ogham Village" in self.hub.published[-1].get("state", "")
                and "Lvl 50" in self.hub.published[-1].get("details", "")
            )
        )

    def test_game_terminates_while_discord_unavailable(self) -> None:
        self.hub.available = False
        self.start_worker()
        self.store.start_session(777, sample_character())
        self.store.update_location(sample_location())
        self.store.end_session()

        snapshot = self.store.snapshot()
        self.assertFalse(snapshot.game_running)
        self.assertIsNone(snapshot.session_start)
        self.assertIsNone(snapshot.character)
        self.assertIsNone(snapshot.location)

        self.hub.available = True
        self.assertTrue(wait_until(lambda: self.hub.clear_count >= 1 or self.hub.connect_attempts >= 2))
        time.sleep(0.15)
        self.assertEqual(self.hub.published, [])

    def test_graceful_shutdown(self) -> None:
        self.start_worker()
        self.store.start_session(888, sample_character())
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        self.assertTrue(self.worker._presence_active)
        published_at_stop = len(self.hub.published)
        clear_before_stop = self.hub.clear_count

        self.stop_event.set()
        stopped = self.worker.stop(timeout=2.0)

        self.assertTrue(stopped)
        self.assertFalse(self.worker._thread.is_alive())
        self.assertEqual(len(self.hub.published), published_at_stop)
        self.assertEqual(self.hub.clear_count, clear_before_stop + 1)
        self.assertGreaterEqual(self.hub.close_count, 1)

    def test_missing_character_information(self) -> None:
        activity = build_activity(self.store.snapshot())
        self.assertEqual(activity["details"], FALLBACK_DETAILS)
        self.assertEqual(activity["state"], FALLBACK_STATE)

        self.start_worker()
        self.store.start_session(999, character=None)
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        published = self.hub.published[-1]
        self.assertEqual(published["details"], FALLBACK_DETAILS)
        self.assertEqual(published["state"], FALLBACK_STATE)
        self.assertEqual(published["start"], 999)
        self.assertNotIn("small_image", published)

    def test_refresh_republishes_unchanged_state(self) -> None:
        self.start_worker()
        self.store.start_session(1010, sample_character())
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 1))
        self.assertTrue(wait_until(lambda: len(self.hub.published) >= 2, timeout=1.0))
        self.assertEqual(self.hub.published[0]["start"], self.hub.published[-1]["start"])


if __name__ == "__main__":
    unittest.main()
