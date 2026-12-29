"""Test doubles for Discord RPC and game process monitoring."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, List, Optional


def wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class FakeProcess:
    def __init__(self, pid: int = 4242, created_at: float = 1_700_000_000.0) -> None:
        self.pid = pid
        self._created_at = created_at
        self.running = True

    def is_running(self) -> bool:
        return self.running

    def create_time(self) -> float:
        return self._created_at


class FakeWriter:
    def __init__(self) -> None:
        self.closed = False
        self.wait_closed_called = False

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.wait_closed_called = True


class FakeDiscordHub:
    def __init__(self) -> None:
        self.available = True
        self.fail_next_update = False
        self.hang_connect = False
        self.update_delay = 0.0
        self.clear_delay = 0.0
        self.hang_update = False
        self.connect_attempts = 0
        self.close_count = 0
        self.clear_count = 0
        self.published: List[Dict[str, Any]] = []
        self.connections: List["FakeConnection"] = []
        self.lock = threading.Lock()

    def factory(self) -> "FakeConnection":
        return FakeConnection(self)


class FakeConnection:
    def __init__(self, hub: FakeDiscordHub) -> None:
        self.hub = hub
        self.connected = False
        self.closed = False

    def connect(self) -> None:
        with self.hub.lock:
            self.hub.connect_attempts += 1
            hang = self.hub.hang_connect
            available = self.hub.available
        if hang:
            time.sleep(0.3)
            raise TimeoutError("Discord handshake timed out")
        if not available:
            raise ConnectionError("Discord unavailable")
        self.connected = True
        with self.hub.lock:
            self.hub.connections.append(self)

    def update(self, **activity: Any) -> None:
        with self.hub.lock:
            fail = self.hub.fail_next_update
            if fail:
                self.hub.fail_next_update = False
            delay = self.hub.update_delay
            hang = self.hub.hang_update
        if hang:
            time.sleep(0.4)
        elif delay:
            time.sleep(delay)
        if fail:
            raise ConnectionError("IPC pipe closed during publication")
        if not self.connected or self.closed:
            raise ConnectionError("Discord connection is closed")
        with self.hub.lock:
            self.hub.published.append(dict(activity))

    def clear(self) -> None:
        with self.hub.lock:
            delay = self.hub.clear_delay
        if delay:
            time.sleep(delay)
        if not self.connected or self.closed:
            raise ConnectionError("Discord connection is closed")
        with self.hub.lock:
            self.hub.clear_count += 1

    def close(self) -> None:
        self.closed = True
        self.connected = False
        with self.hub.lock:
            self.hub.close_count += 1


def sample_character(**overrides: Any) -> Dict[str, str]:
    data = {
        "username": "Exile",
        "ascension_class": "Deadeye",
        "base_class": "Ranger",
        "level": "42",
    }
    data.update(overrides)
    return data


def client_line(
    timestamp: str,
    body: str,
    *,
    level: str = "INFO",
    client: int = 308,
) -> str:
    return f"{timestamp} 31285459 3ef23181 [{level} Client {client}] {body}\n"


def opening_line(timestamp: str) -> str:
    return f"{timestamp} ***** LOG FILE OPENING *****\n"


def sample_location(**overrides: Any) -> Dict[str, str]:
    data = {
        "location_name": "Clearfell",
        "location_level": "2",
    }
    data.update(overrides)
    return data
