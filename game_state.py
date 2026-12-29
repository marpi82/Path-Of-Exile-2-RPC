"""Thread-safe snapshot of the latest observed game state."""

from __future__ import annotations

import threading
import time
from copy import deepcopy
from dataclasses import dataclass, replace
from enum import Enum
from typing import Any, Dict, Optional


FALLBACK_DETAILS = "Path of Exile 2"
FALLBACK_STATE = "In game"
FALLBACK_MENU_STATE = "In menus"


class GameplayState(Enum):
    UNKNOWN = "UNKNOWN"
    MENU = "MENU"
    LOADING_AREA = "LOADING_AREA"
    IN_GAME = "IN_GAME"


@dataclass(frozen=True)
class GameState:
    """Latest game snapshot. Character identity is unknown until proven."""

    game_running: bool = False
    session_id: int = 0
    session_start: Optional[int] = None
    character: Optional[Dict[str, Any]] = None
    location: Optional[Dict[str, Any]] = None
    gameplay_state: GameplayState = GameplayState.UNKNOWN
    loading_duration: Optional[float] = None
    revision: int = 0


class GameStateStore:
    """Single-slot store. Readers always observe the newest snapshot."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._state = GameState()

    def snapshot(self) -> GameState:
        with self._condition:
            return self._copy_locked()

    def start_session(
        self,
        session_start: int,
        character: Optional[Dict[str, Any]] = None,
        location: Optional[Dict[str, Any]] = None,
        gameplay_state: GameplayState = GameplayState.UNKNOWN,
        loading_duration: Optional[float] = None,
    ) -> GameState:
        with self._condition:
            self._state = GameState(
                game_running=True,
                session_id=self._state.session_id + 1,
                session_start=int(session_start),
                character=deepcopy(character) if character else None,
                location=deepcopy(location) if location else None,
                gameplay_state=gameplay_state,
                loading_duration=loading_duration,
                revision=self._state.revision + 1,
            )
            self._condition.notify_all()
            return self._copy_locked()

    def update_character(self, character: Optional[Dict[str, Any]]) -> GameState:
        with self._condition:
            if not self._state.game_running:
                return self._copy_locked()
            self._state = replace(
                self._state,
                character=deepcopy(character) if character else None,
                revision=self._state.revision + 1,
            )
            self._condition.notify_all()
            return self._copy_locked()

    def update_location(self, location: Optional[Dict[str, Any]]) -> GameState:
        with self._condition:
            if not self._state.game_running:
                return self._copy_locked()
            self._state = replace(
                self._state,
                location=deepcopy(location) if location else None,
                revision=self._state.revision + 1,
            )
            self._condition.notify_all()
            return self._copy_locked()

    def apply_gameplay(
        self,
        *,
        character: Optional[Dict[str, Any]],
        location: Optional[Dict[str, Any]],
        gameplay_state: GameplayState,
        loading_duration: Optional[float] = None,
    ) -> GameState:
        with self._condition:
            if not self._state.game_running:
                return self._copy_locked()
            next_character = deepcopy(character) if character else None
            next_location = deepcopy(location) if location else None
            if (
                self._state.character == next_character
                and self._state.location == next_location
                and self._state.gameplay_state == gameplay_state
                and self._state.loading_duration == loading_duration
            ):
                return self._copy_locked()
            self._state = replace(
                self._state,
                character=next_character,
                location=next_location,
                gameplay_state=gameplay_state,
                loading_duration=loading_duration,
                revision=self._state.revision + 1,
            )
            self._condition.notify_all()
            return self._copy_locked()

    def end_session(self) -> GameState:
        with self._condition:
            if not self._state.game_running and self._state.character is None:
                return self._copy_locked()
            self._state = GameState(
                game_running=False,
                session_id=self._state.session_id,
                session_start=None,
                character=None,
                location=None,
                gameplay_state=GameplayState.UNKNOWN,
                loading_duration=None,
                revision=self._state.revision + 1,
            )
            self._condition.notify_all()
            return self._copy_locked()

    def wake(self) -> None:
        with self._condition:
            self._condition.notify_all()

    def wait_for_change(
        self,
        revision: int,
        timeout: float,
        stop_event: Optional[threading.Event] = None,
    ) -> GameState:
        deadline = time.monotonic() + timeout
        with self._condition:
            while self._state.revision == revision:
                if stop_event is not None and stop_event.is_set():
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(remaining)
            return self._copy_locked()

    def _copy_locked(self) -> GameState:
        return GameState(
            game_running=self._state.game_running,
            session_id=self._state.session_id,
            session_start=self._state.session_start,
            character=deepcopy(self._state.character),
            location=deepcopy(self._state.location),
            gameplay_state=self._state.gameplay_state,
            loading_duration=self._state.loading_duration,
            revision=self._state.revision,
        )


def format_character_details(character: Optional[Dict[str, Any]]) -> str:
    if not character:
        return FALLBACK_DETAILS

    username = character.get("username")
    base_class = character.get("base_class")
    level = character.get("level")
    if not username or not base_class or not level:
        return FALLBACK_DETAILS

    ascension = character.get("ascension_class") or "Unknown"
    details = f"{username} ({base_class}"
    if ascension != "Unknown":
        details += f" | {ascension}"
    details += f" - Lvl {level})"
    return details


def format_location_state(
    location: Optional[Dict[str, Any]],
    gameplay_state: GameplayState = GameplayState.UNKNOWN,
) -> str:
    if gameplay_state == GameplayState.MENU:
        return FALLBACK_MENU_STATE
    if not location:
        return FALLBACK_STATE

    name = location.get("location_name")
    level = location.get("location_level")
    if name and level:
        return f"In: {name} (Lvl {level})"
    if name:
        return f"In: {name}"
    return FALLBACK_STATE


def format_small_image(character: Optional[Dict[str, Any]]) -> Optional[str]:
    if not character:
        return None
    ascension = character.get("ascension_class")
    if not ascension:
        return None
    return str(ascension).lower().replace(" ", "_")


def build_activity(state: GameState) -> Dict[str, Any]:
    activity = {
        "details": format_character_details(state.character),
        "state": format_location_state(state.location, state.gameplay_state),
        "start": state.session_start,
    }
    small_image = format_small_image(state.character)
    if small_image:
        activity["small_image"] = small_image
    return activity
