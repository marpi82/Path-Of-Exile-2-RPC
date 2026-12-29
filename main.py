import json
import logging
import os
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Callable, Dict, List, Optional

import psutil

from game_state import GameStateStore
from gameplay import (
    REGEX_LEVEL,
    GameplayTracker,
    IdentityBoundary,
    current_session_lines,
    parse_system_record,
)
from log_tail import LogTailer
from rpc_worker import CLIENT_ID, RpcWorker

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)

PROJECT_DIR = Path(__file__).resolve().parent
PROCESS_DETECT_INTERVAL = 3.0
LOG_POLL_INTERVAL = 1.0
LOCATIONS_DOWNLOAD_TIMEOUT = 10.0
SHUTDOWN_POLL_INTERVAL = 0.2
_SIGNAL_SHUTDOWN = False


class CharacterClass(Enum):
    MERCENARY = "Mercenary"
    MONK = "Monk"
    RANGER = "Ranger"
    SORCERESS = "Sorceress"
    WARRIOR = "Warrior"
    WITCH = "Witch"
    HUNTRESS = "Huntress"

    def get_ascendencies(self) -> Optional[List["ClassAscendency"]]:
        return {
            CharacterClass.MERCENARY: [
                ClassAscendency.WITCHHUNTER,
                ClassAscendency.GEMLING_LEGIONNAIRE,
            ],
            CharacterClass.MONK: [
                ClassAscendency.ACOLYTE_OF_CHAYULA,
                ClassAscendency.INVOKER,
            ],
            CharacterClass.RANGER: [
                ClassAscendency.DEADEYE,
                ClassAscendency.PATHFINDER,
            ],
            CharacterClass.SORCERESS: [
                ClassAscendency.CHRONOMANCER,
                ClassAscendency.STORMWEAVER,
            ],
            CharacterClass.WARRIOR: [
                ClassAscendency.TITAN,
                ClassAscendency.WARBRINGER,
            ],
            CharacterClass.WITCH: [
                ClassAscendency.BLOOD_MAGE,
                ClassAscendency.INFERNALIST,
            ],
            CharacterClass.HUNTRESS: [
                ClassAscendency.RITUALIST,
                ClassAscendency.AMAZON,
            ],
        }.get(self)


class ClassAscendency(Enum):
    WITCHHUNTER = "Witchhunter"
    GEMLING_LEGIONNAIRE = "Gemling Legionnaire"
    ACOLYTE_OF_CHAYULA = "Acolyte of Chayula"
    INVOKER = "Invoker"
    DEADEYE = "Deadeye"
    PATHFINDER = "Pathfinder"
    CHRONOMANCER = "Chronomancer"
    STORMWEAVER = "Stormweaver"
    TITAN = "Titan"
    WARBRINGER = "Warbringer"
    BLOOD_MAGE = "Blood Mage"
    INFERNALIST = "Infernalist"
    RITUALIST = "Ritualist"
    AMAZON = "Amazon"
    SMITH_OF_KITAVA = "Smith of Kitava"
    LICH = "Lich"
    TACTICIAN = "Tactician"

    def get_class(self) -> CharacterClass:
        return {
            ClassAscendency.WITCHHUNTER: CharacterClass.MERCENARY,
            ClassAscendency.GEMLING_LEGIONNAIRE: CharacterClass.MERCENARY,
            ClassAscendency.TACTICIAN: CharacterClass.MERCENARY,
            ClassAscendency.ACOLYTE_OF_CHAYULA: CharacterClass.MONK,
            ClassAscendency.INVOKER: CharacterClass.MONK,
            ClassAscendency.DEADEYE: CharacterClass.RANGER,
            ClassAscendency.PATHFINDER: CharacterClass.RANGER,
            ClassAscendency.CHRONOMANCER: CharacterClass.SORCERESS,
            ClassAscendency.STORMWEAVER: CharacterClass.SORCERESS,
            ClassAscendency.TITAN: CharacterClass.WARRIOR,
            ClassAscendency.WARBRINGER: CharacterClass.WARRIOR,
            ClassAscendency.SMITH_OF_KITAVA: CharacterClass.WARRIOR,
            ClassAscendency.BLOOD_MAGE: CharacterClass.WITCH,
            ClassAscendency.INFERNALIST: CharacterClass.WITCH,
            ClassAscendency.LICH: CharacterClass.WITCH,
            ClassAscendency.RITUALIST: CharacterClass.HUNTRESS,
            ClassAscendency.AMAZON: CharacterClass.HUNTRESS,
        }[self]


regex_level = REGEX_LEVEL
regex_instance = re.compile(r'Generating level (\d+) area "([^"]+)" with seed (\d+)')


def resource_dir() -> Path:
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        return Path(sys._MEIPASS)
    return PROJECT_DIR


@dataclass
class GameSession:
    process: object
    log_path: Path
    started_at: int
    created_at: float = field(default=0.0)

    def __post_init__(self) -> None:
        if not self.created_at:
            self.created_at = float(self.started_at)


STEAM_CLIENT_LOG_RELATIVE_PATHS = (
    ".steam/steam/steamapps/common/Path of Exile 2/logs/Client.txt",
    ".steam/root/steamapps/common/Path of Exile 2/logs/Client.txt",
    ".local/share/Steam/steamapps/common/Path of Exile 2/logs/Client.txt",
    ".steam/debian-installation/steamapps/common/Path of Exile 2/logs/Client.txt",
    ".var/app/com.valvesoftware.Steam/.local/share/Steam/steamapps/common/Path of Exile 2/logs/Client.txt",
)


def linux_log_path() -> Path:
    override = os.environ.get("POE2_LOG_PATH")
    if override:
        return Path(override).expanduser()
    candidates = [Path.home() / relative for relative in STEAM_CLIENT_LOG_RELATIVE_PATHS]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return candidates[0]


def process_is_running(process: object) -> bool:
    try:
        is_running = getattr(process, "is_running", None)
        if not callable(is_running) or not bool(is_running()):
            return False
        status_fn = getattr(process, "status", None)
        if callable(status_fn):
            status = status_fn()
            if status in {
                getattr(psutil, "STATUS_ZOMBIE", "zombie"),
                getattr(psutil, "STATUS_DEAD", "dead"),
            }:
                return False
        return True
    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
        return False


def find_game_session() -> Optional[GameSession]:
    linux_log = linux_log_path()

    for process in psutil.process_iter(["name", "exe", "cmdline"]):
        try:
            info = process.info
            name = (info.get("name") or "").lower()
            exe = info.get("exe") or ""
            cmdline = info.get("cmdline") or []

            # Native Windows process
            if name == "pathofexilesteam.exe" and os.name == "nt":
                if not process_is_running(process):
                    continue
                if exe:
                    log_path = Path(exe).parent / "logs/Client.txt"
                    if log_path.is_file():
                        logging.info(f"Found game log: {log_path}")
                        created_at = float(process.create_time())
                        return GameSession(
                            process=process,
                            log_path=log_path,
                            started_at=int(created_at),
                            created_at=created_at,
                        )

            # Linux / Steam Proton process
            if os.name == "posix" and cmdline:
                executable = cmdline[0].replace(chr(92), "/")
                executable = executable.rsplit("/", 1)[-1].lower()

                if executable == "pathofexilesteam.exe":
                    if not process_is_running(process):
                        continue
                    if linux_log.is_file():
                        logging.info(f"Found Proton game PID: {process.pid}")
                        logging.info(f"Found game log: {linux_log}")
                        created_at = float(process.create_time())
                        return GameSession(
                            process=process,
                            log_path=linux_log,
                            started_at=int(created_at),
                            created_at=created_at,
                        )

        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    return None


def wait_for_game_session(
    stop_event: threading.Event,
    detect_interval: float = PROCESS_DETECT_INTERVAL,
    session_finder: Callable[[], Optional[GameSession]] = find_game_session,
) -> Optional[GameSession]:
    logging.info("Waiting for the game start..")
    while not stop_event.is_set():
        session = session_finder()
        if session is not None:
            return session
        interruptible_wait(stop_event, detect_interval)
    return None


def load_locations():
    file_path = resource_dir() / "locations.json"
    cache_path = PROJECT_DIR / "locations.json"
    url = "https://raw.githubusercontent.com/ezbooz/Path-Of-Exile-2-RPC/refs/heads/main/locations.json"

    for candidate in (cache_path, file_path):
        if candidate.exists():
            try:
                with candidate.open("r", encoding="utf-8") as f:
                    data = json.load(f)
                    logging.info("Loaded locations from local cache.")
                    return data.get("areas", {})
            except Exception as e:
                logging.error(f"Error reading cached locations: {e}")
                return {}

    try:
        import urllib.request

        with urllib.request.urlopen(url, timeout=LOCATIONS_DOWNLOAD_TIMEOUT) as response:
            data = json.load(response)
        with cache_path.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=4)
        logging.info("Downloaded and cached locations.")
        return data.get("areas", {})
    except Exception as e:
        logging.error(f"Failed to fetch locations from the server: {e}")
        return {}


def determine_location(area_name: str, locations: Dict[str, str]) -> Optional[str]:
    normalized_area_name = area_name

    if area_name.startswith("Map"):
        normalized_area_name = area_name[3:].split("_")[0]

    if normalized_area_name in locations.values():
        return normalized_area_name
    else:
        for key, value in locations.items():
            if normalized_area_name == key or normalized_area_name == value:
                return value

    return normalized_area_name


def find_last_level_up(line: str, regex_level: re.Pattern) -> Optional[Dict[str, str]]:
    record = parse_system_record(line)
    if record is None:
        return None
    if match := regex_level.match(record["body"]):
        username, base_class, level = match.groups()
        base_class = base_class.strip()
        try:
            if base_class in ClassAscendency._value2member_map_:
                ascension_class = base_class
                base_class = ClassAscendency(base_class).get_class().value
            else:
                ascension_class = "Unknown"
        except Exception:
            ascension_class = "Unknown"
        return {
            "username": username,
            "ascension_class": ascension_class,
            "base_class": base_class,
            "level": level,
        }
    return None


def get_last_level_up(
    log_file_path: Path, regex_level: re.Pattern
) -> Optional[Dict[str, str]]:
    try:
        with log_file_path.open("r", encoding="utf-8") as log_file:
            lines = log_file.readlines()
            for line in reversed(lines):
                parsed = find_last_level_up(line, regex_level)
                if parsed:
                    return parsed
    except Exception:
        pass
    return None


def find_instance(
    line: str, regex_instance: re.Pattern, locations: Dict[str, str]
) -> Optional[Dict[str, str]]:
    record = parse_system_record(line)
    if record is None:
        return None
    if match := regex_instance.match(record["body"]):
        level, area_name, seed = match.groups()
        location_name = determine_location(area_name, locations)
        return {
            "location_name": location_name or area_name,
            "location_level": level,
        }
    return None


class GameMonitor:
    """Watches the game process and Client.txt independently of Discord."""

    def __init__(
        self,
        store: GameStateStore,
        stop_event: threading.Event,
        locations: Optional[Dict[str, str]] = None,
        *,
        poll_interval: float = LOG_POLL_INTERVAL,
        detect_interval: float = PROCESS_DETECT_INTERVAL,
        session_waiter: Optional[Callable[[], Optional[GameSession]]] = None,
    ) -> None:
        self.store = store
        self.stop_event = stop_event
        self.locations = locations if locations is not None else {}
        self.poll_interval = poll_interval
        self.detect_interval = detect_interval
        self.session_waiter = session_waiter
        self._identity_key: Optional[tuple] = None
        self._identity_boundary: Optional[IdentityBoundary] = None

    def run(self, max_sessions: Optional[int] = None) -> None:
        completed = 0
        while not shutdown_requested(self.stop_event):
            session = self._wait_for_session()
            if session is None:
                break
            try:
                self.monitor_session(session)
            finally:
                self.store.end_session()
                logging.info("Game session ended.")
            completed += 1
            if max_sessions is not None and completed >= max_sessions:
                break
            interruptible_wait(self.stop_event, self.detect_interval)

    def _wait_for_session(self) -> Optional[GameSession]:
        if self.session_waiter is not None:
            return self.session_waiter()
        return wait_for_game_session(
            self.stop_event,
            detect_interval=self.detect_interval,
        )

    def _identity_for(self, session: GameSession) -> IdentityBoundary:
        key = (session.process.pid, session.created_at)
        if self._identity_boundary is None or self._identity_key != key:
            self._identity_key = key
            self._identity_boundary = IdentityBoundary()
        return self._identity_boundary

    def _tracker(self) -> GameplayTracker:
        return GameplayTracker(
            self.locations,
            parse_level_up=lambda line: find_last_level_up(line, regex_level),
            resolve_location=determine_location,
        )

    def _tracker_for(self, session: GameSession) -> GameplayTracker:
        return GameplayTracker(
            self.locations,
            parse_level_up=lambda line: find_last_level_up(line, regex_level),
            resolve_location=determine_location,
            created_at=session.created_at,
            identity_boundary=self._identity_for(session),
        )

    def _publish_tracker(self, tracker: GameplayTracker) -> None:
        fields = tracker.snapshot_fields()
        self.store.apply_gameplay(
            character=fields["character"],
            location=fields["location"],
            gameplay_state=fields["gameplay_state"],
            loading_duration=fields["loading_duration"],
        )

    def _apply_session_lines(
        self,
        tracker: GameplayTracker,
        lines: List[str],
        created_at: float,
    ) -> bool:
        changed = False
        for line in current_session_lines(lines, created_at):
            if tracker.apply_line(line):
                changed = True
        return changed

    def monitor_session(self, session: GameSession) -> None:
        self._identity_for(session)
        tailer = LogTailer(session.log_path)
        tracker = self._tracker_for(session)
        first = True
        try:
            while not shutdown_requested(self.stop_event) and process_is_running(
                session.process
            ):
                try:
                    lines, lost = tailer.read_records()
                except OSError as exc:
                    logging.warning("Failed to read Client.txt: %s", exc)
                    tailer.close()
                    tracker.reset()
                    if not first:
                        self._publish_tracker(tracker)
                    interruptible_wait(self.stop_event, self.poll_interval)
                    continue

                if lost:
                    logging.warning("Client.txt continuity lost; reconstructing session.")
                    tracker.reset()
                changed = self._apply_session_lines(tracker, lines, session.created_at)
                if first:
                    fields = tracker.snapshot_fields()
                    self.store.start_session(
                        session.started_at,
                        character=fields["character"],
                        location=fields["location"],
                        gameplay_state=fields["gameplay_state"],
                        loading_duration=fields["loading_duration"],
                    )
                    first = False
                elif lost or changed:
                    self._publish_tracker(tracker)
                interruptible_wait(self.stop_event, self.poll_interval)
        except Exception as exc:
            logging.warning("Game session monitor stopped: %s", exc)
        finally:
            tailer.close()


def shutdown_requested(stop_event: threading.Event) -> bool:
    if _SIGNAL_SHUTDOWN and not stop_event.is_set():
        stop_event.set()
        logging.info("Shutdown requested.")
    return stop_event.is_set() or _SIGNAL_SHUTDOWN


def interruptible_wait(stop_event: threading.Event, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if shutdown_requested(stop_event):
            return
        remaining = deadline - time.monotonic()
        stop_event.wait(min(SHUTDOWN_POLL_INTERVAL, max(remaining, 0.0)))
    shutdown_requested(stop_event)


def install_signal_handlers(stop_event: threading.Event) -> None:
    def _handle_stop(_signum, _frame) -> None:
        global _SIGNAL_SHUTDOWN
        _SIGNAL_SHUTDOWN = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)


def main() -> None:
    stop_event = threading.Event()
    install_signal_handlers(stop_event)

    store = GameStateStore()
    worker = RpcWorker(
        store,
        CLIENT_ID,
        stop_event=stop_event,
        shutdown_probe=lambda: _SIGNAL_SHUTDOWN,
    )
    worker.start()

    try:
        locations = load_locations()
        monitor = GameMonitor(store, stop_event, locations)
        monitor.run()
    finally:
        stop_event.set()
        if not worker.stop():
            logging.error("Discord RPC worker shutdown was incomplete.")
        logging.info("Monitor stopped.")


if __name__ == "__main__":
    main()
