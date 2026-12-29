"""Conservative Client.txt gameplay state tracking."""

from __future__ import annotations

import math
import re
from copy import deepcopy
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

from game_state import GameplayState


LOG_TIMESTAMP_RE = re.compile(r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})")
LOG_OPENING_MARKER = "***** LOG FILE OPENING *****"
OPENING_LINE_RE = re.compile(
    r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) \*{5} LOG FILE OPENING \*{5}\s*$"
)
SYSTEM_LINE_RE = re.compile(
    r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) \d+ [0-9a-fA-F]+ "
    r"\[(?:INFO|DEBUG|WARN|CRIT) Client \d+\] (.*)$"
)
REGEX_LEVEL = re.compile(r"^: (\w+) \(([\w\s]+)\) is now level (\d+)$")
REGEX_GENERATE = re.compile(r'^Generating level (\d+) area "([^"]+)" with seed (\d+)$')
REGEX_LOADING = re.compile(
    r"^\[LOADING SCREEN\] \((.+)\) Duration = ([0-9.]+) seconds$"
)
REGEX_SCENE = re.compile(r"^\[SCENE\] Set Source \[([^\]]*)\]$")
REGEX_LOGIN = re.compile(r"^Async connecting to \S*login\.pathofexile2\.com")
REGEX_ACT_OVERLAY = re.compile(r"^Act \d+$")
MENU_SCENE_SOURCES = {"(unknown)"}


def parse_log_timestamp(line: str) -> Optional[float]:
    match = LOG_TIMESTAMP_RE.match(line)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y/%m/%d %H:%M:%S").timestamp()
    except ValueError:
        return None


def parse_opening_timestamp(line: str) -> Optional[float]:
    match = OPENING_LINE_RE.match(line.strip("\r\n"))
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y/%m/%d %H:%M:%S").timestamp()
    except ValueError:
        return None


def parse_system_record(line: str) -> Optional[Dict[str, str]]:
    """Return a validated Client.txt system record, excluding chat."""
    match = SYSTEM_LINE_RE.match(line.rstrip("\r\n"))
    if not match:
        return None
    body = match.group(2)
    if body.startswith("#"):
        return None
    return {
        "timestamp_text": match.group(1),
        "body": body,
    }


def timestamp_overlaps_session(timestamp: float, created_at: float) -> bool:
    """Client.txt stores whole seconds. A record overlaps if its second is not entirely before start."""
    return timestamp + 1.0 > created_at


def is_trusted_opening(line: str, created_at: float) -> bool:
    timestamp = parse_opening_timestamp(line)
    if timestamp is None:
        return False
    return timestamp_overlaps_session(timestamp, created_at)


def current_session_lines(
    lines: Iterable[str], created_at: float
) -> List[str]:
    """Keep only log lines that belong to the current game process session."""
    selected: List[str] = []
    for line in lines:
        if LOG_OPENING_MARKER in line:
            if is_trusted_opening(line, created_at):
                selected.append(line)
            continue
        timestamp = parse_log_timestamp(line)
        if timestamp is not None and timestamp_overlaps_session(timestamp, created_at):
            selected.append(line)
    return selected


def identity_timestamp_allowed(
    line: str,
    created_at: float,
    trusted_opening_seen: bool,
    identity_epoch: Optional[float] = None,
) -> bool:
    timestamp = parse_log_timestamp(line)
    if timestamp is None:
        return False
    if identity_epoch is not None and timestamp <= identity_epoch:
        # Same-second or older identity evidence is ambiguous after an epoch change.
        return False
    if trusted_opening_seen:
        return timestamp_overlaps_session(timestamp, created_at)
    # Without a trusted opening, same-second records are ambiguous.
    return timestamp > math.floor(created_at)


def split_complete_records(buffer: bytes) -> tuple[List[str], bytes]:
    """Split newline-terminated records, holding incomplete UTF-8 tails."""
    if not buffer:
        return [], b""

    last_newline = buffer.rfind(b"\n")
    if last_newline < 0:
        return [], _hold_incomplete_utf8(buffer)

    complete = buffer[: last_newline + 1]
    remainder = _hold_incomplete_utf8(buffer[last_newline + 1 :])
    lines = [
        chunk.decode("utf-8", errors="replace")
        for chunk in complete.splitlines(keepends=True)
    ]
    return lines, remainder


def _hold_incomplete_utf8(data: bytes) -> bytes:
    if not data:
        return b""
    for size in range(1, min(4, len(data)) + 1):
        tail = data[-size:]
        try:
            tail.decode("utf-8")
        except UnicodeDecodeError as exc:
            if exc.reason == "unexpected end of data" and exc.start == 0:
                return data
        else:
            return data
    return data


class IdentityBoundary:
    """Process-owned monotonic identity invalidation timestamp."""

    def __init__(self) -> None:
        self._epoch: Optional[float] = None

    @property
    def epoch(self) -> Optional[float]:
        return self._epoch

    def advance(self, ts: float) -> None:
        if not isinstance(ts, (int, float)) or isinstance(ts, bool):
            return
        value = float(ts)
        if self._epoch is None or value > self._epoch:
            self._epoch = value


class GameplayTracker:
    """Replay reliable log events into a conservative gameplay snapshot."""

    def __init__(
        self,
        locations: Optional[Dict[str, str]] = None,
        parse_level_up=None,
        resolve_location=None,
        created_at: Optional[float] = None,
        identity_boundary: Optional[IdentityBoundary] = None,
    ) -> None:
        self.locations = locations or {}
        self.parse_level_up = parse_level_up
        self.resolve_location = resolve_location
        self.created_at = created_at
        self.trusted_opening_seen = created_at is None
        self._identity_boundary = (
            identity_boundary if identity_boundary is not None else IdentityBoundary()
        )
        self.gameplay_state = GameplayState.UNKNOWN
        self.character: Optional[Dict[str, Any]] = None
        self.location: Optional[Dict[str, Any]] = None
        self.loading_duration: Optional[float] = None
        self.pending_generate: Optional[Dict[str, str]] = None

    @property
    def identity_epoch(self) -> Optional[float]:
        return self._identity_boundary.epoch

    def reset(self) -> None:
        # Replay fields may be discarded. The process-owned boundary survives.
        self.trusted_opening_seen = self.created_at is None
        self.gameplay_state = GameplayState.UNKNOWN
        self.character = None
        self.location = None
        self.loading_duration = None
        self.pending_generate = None

    def snapshot_fields(self) -> Dict[str, Any]:
        return {
            "character": deepcopy(self.character),
            "location": deepcopy(self.location),
            "gameplay_state": self.gameplay_state,
            "loading_duration": self.loading_duration,
        }

    def apply_line(self, line: str) -> bool:
        before = self.snapshot_fields()
        self._apply_line(line)
        return self.snapshot_fields() != before

    def _apply_line(self, line: str) -> None:
        if LOG_OPENING_MARKER in line:
            if self.created_at is None or is_trusted_opening(line, self.created_at):
                self.trusted_opening_seen = True
                opening_ts = parse_opening_timestamp(line)
                if opening_ts is not None:
                    self._advance_identity_epoch(opening_ts)
                self._enter_menu()
            return

        record = parse_system_record(line)
        if record is None:
            return
        body = record["body"]

        if REGEX_LOGIN.search(body):
            self._note_identity_epoch(line)
            self._enter_menu()
            return

        scene_match = REGEX_SCENE.search(body)
        if scene_match:
            self._handle_scene(scene_match.group(1), line)
            return

        generate_match = REGEX_GENERATE.search(body)
        if generate_match:
            self._handle_generate(generate_match.group(1), generate_match.group(2))
            return

        loading_match = REGEX_LOADING.search(body)
        if loading_match:
            self._handle_loading(loading_match.group(1), loading_match.group(2))
            return

        if self.parse_level_up is not None:
            if self.created_at is not None and not identity_timestamp_allowed(
                line,
                self.created_at,
                self.trusted_opening_seen,
                self.identity_epoch,
            ):
                return
            if self.created_at is None and self.identity_epoch is not None:
                timestamp = parse_log_timestamp(line)
                if timestamp is None or timestamp <= self.identity_epoch:
                    return
            level_info = self.parse_level_up(line)
            if level_info:
                self._handle_level_up(level_info)

    def _handle_scene(self, source: str, line: str = "") -> None:
        if source in MENU_SCENE_SOURCES:
            if line:
                self._note_identity_epoch(line)
            self._enter_menu()
            return
        if source in {"(null)", ""} or REGEX_ACT_OVERLAY.match(source):
            return
        # Other SCENE sources, including area names, are not location changes.

    def _handle_generate(self, area_level: str, area_id: str) -> None:
        fallback_name = area_id
        if self.resolve_location is not None:
            fallback_name = self.resolve_location(area_id, self.locations) or area_id
        self.pending_generate = {
            "area_id": area_id,
            "location_level": area_level,
            "fallback_name": fallback_name,
        }
        self.location = {
            "location_name": fallback_name,
            "location_level": area_level,
        }
        self.loading_duration = None
        self.gameplay_state = GameplayState.LOADING_AREA

    def _handle_loading(self, area_name: str, duration_text: str) -> None:
        location: Dict[str, Any] = {"location_name": area_name}
        if self.pending_generate is not None:
            location_level = self.pending_generate.get("location_level")
            if location_level:
                location["location_level"] = location_level
        self.location = location
        try:
            self.loading_duration = float(duration_text)
        except ValueError:
            self.loading_duration = None
        self.pending_generate = None
        self.gameplay_state = GameplayState.IN_GAME

    def _handle_level_up(self, level_info: Dict[str, str]) -> None:
        if self.gameplay_state == GameplayState.MENU:
            return
        self.character = dict(level_info)
        if self.gameplay_state == GameplayState.UNKNOWN:
            self.gameplay_state = GameplayState.IN_GAME

    def _advance_identity_epoch(self, timestamp: float) -> None:
        self._identity_boundary.advance(timestamp)

    def _note_identity_epoch(self, line: str) -> None:
        timestamp = parse_log_timestamp(line)
        if timestamp is None:
            return
        self._advance_identity_epoch(timestamp)

    def _enter_menu(self) -> None:
        self.gameplay_state = GameplayState.MENU
        self.character = None
        self.location = None
        self.loading_duration = None
        self.pending_generate = None
