"""Discord RPC connection management isolated from game monitoring."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import struct
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, Optional, Protocol, Tuple

from pypresence import Presence
from pypresence.exceptions import (
    DiscordError,
    DiscordNotFound,
    InvalidID,
    InvalidPipe,
    ServerError,
)
from pypresence.payloads import Payload
from pypresence.utils import get_ipc_path

from game_state import GameState, GameStateStore, build_activity


CLIENT_ID = "1315800372207419504"
DEFAULT_RECONNECT_INTERVAL = 5.0
DEFAULT_REFRESH_INTERVAL = 15.0
DEFAULT_IPC_TIMEOUT = 3.0
DEFAULT_MIN_PUBLISH_INTERVAL = 1.0
DEFAULT_SHUTDOWN_TIMEOUT = 8.0
IPC_OP_FRAME = 1
IPC_OP_CLOSE = 2
SHUTDOWN_POLL_INTERVAL = 0.05


class RpcConnection(Protocol):
    def connect(self) -> None: ...

    def update(self, **activity: Any) -> None: ...

    def clear(self) -> None: ...

    def close(self) -> Optional[bool]: ...


def activity_fingerprint(activity: Dict[str, Any]) -> Tuple[Any, ...]:
    return (
        activity.get("details"),
        activity.get("state"),
        activity.get("start"),
        activity.get("small_image"),
    )


def _call_with_timeout(func: Callable[[], Any], timeout: float, description: str) -> Any:
    result: Dict[str, Any] = {}
    done = threading.Event()

    def runner() -> None:
        try:
            result["value"] = func()
        except Exception as exc:  # noqa: BLE001 - surfaced to the caller
            result["error"] = exc
        finally:
            done.set()

    thread = threading.Thread(target=runner, name="discord-ipc-probe", daemon=True)
    thread.start()
    if not done.wait(timeout):
        raise TimeoutError(f"Timed out while {description}")
    if "error" in result:
        raise result["error"]
    return result.get("value")


def _unix_ipc_directories() -> list[str]:
    tempdir = os.environ.get("XDG_RUNTIME_DIR")
    if not tempdir:
        runtime_dir = f"/run/user/{os.getuid()}"
        tempdir = runtime_dir if os.path.exists(runtime_dir) else tempfile.gettempdir()

    relative_paths = [
        ".",
        "..",
        "snap.discord",
        "app/com.discordapp.Discord",
        "app/com.discordapp.DiscordCanary",
    ]
    return [os.path.abspath(os.path.join(tempdir, path)) for path in relative_paths]


def _unix_ipc_connectable(path: str, timeout: float) -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(timeout)
            client.connect(path)
        return True
    except OSError:
        return False


def find_unix_ipc_path(timeout: float) -> Optional[str]:
    deadline = time.monotonic() + timeout
    for directory in _unix_ipc_directories():
        if time.monotonic() >= deadline:
            raise TimeoutError("Timed out locating Discord IPC socket")
        if not os.path.isdir(directory):
            continue
        try:
            entries = list(os.scandir(directory))
        except OSError:
            continue
        for entry in entries:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Timed out locating Discord IPC socket")
            if not entry.name.startswith("discord-ipc-"):
                continue
            if _unix_ipc_connectable(entry.path, remaining):
                return entry.path
    return None


def resolve_discord_ipc_path(timeout: float) -> Optional[str]:
    """Locate a Discord IPC endpoint without relying on unbounded library probes."""
    if sys.platform == "win32":
        return _call_with_timeout(
            lambda: get_ipc_path(),
            timeout,
            "locating Discord IPC pipe",
        )
    return find_unix_ipc_path(timeout)


def remaining_timeout(timeout: float, deadline: Optional[float] = None) -> float:
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Timed out reading Discord IPC response")
    return min(timeout, remaining)


async def read_exactly(
    reader: Any,
    size: int,
    timeout: float,
    deadline: Optional[float] = None,
) -> bytes:
    """Read an exact byte count from a stream that may fragment responses."""
    if size < 0:
        raise InvalidPipe()
    buffer = bytearray()
    frame_deadline = time.monotonic() + timeout if deadline is None else deadline
    while len(buffer) < size:
        remaining = remaining_timeout(timeout, frame_deadline)
        chunk = await asyncio.wait_for(reader.read(size - len(buffer)), remaining)
        if not chunk:
            raise InvalidPipe()
        buffer.extend(chunk)
    return bytes(buffer)


async def read_ipc_frame(
    reader: Any,
    timeout: float,
    deadline: Optional[float] = None,
) -> Dict[str, Any]:
    frame_deadline = time.monotonic() + timeout if deadline is None else min(
        deadline, time.monotonic() + timeout
    )
    preamble = await read_exactly(reader, 8, timeout, frame_deadline)
    opcode, length = struct.unpack("<ii", preamble)
    if opcode == IPC_OP_CLOSE or opcode != IPC_OP_FRAME:
        raise InvalidPipe()
    if length < 0 or length > 1_000_000:
        raise InvalidPipe()
    raw = await read_exactly(reader, length, timeout, frame_deadline)
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise InvalidPipe()
    return payload


def validate_command_response(
    payload: Dict[str, Any],
    *,
    nonce: Optional[str] = None,
    cmd: Optional[str] = None,
) -> Dict[str, Any]:
    if payload.get("evt") == "ERROR":
        data = payload.get("data") or {}
        message = data.get("message") if isinstance(data, dict) else None
        raise ServerError(str(message or "rejected"))
    if nonce is not None and payload.get("nonce") != nonce:
        raise InvalidPipe()
    if cmd is not None and payload.get("cmd") not in (None, cmd):
        raise InvalidPipe()
    return payload


def close_stream_writer(
    writer: Any,
    loop: Optional[asyncio.AbstractEventLoop],
    timeout: float,
    deadline_getter: Optional[Callable[[], Optional[float]]] = None,
) -> bool:
    if writer is None:
        return True

    closed_ok = True
    try:
        writer.close()
    except Exception as exc:  # noqa: BLE001
        closed_ok = False
        logging.debug("Failed to close Discord IPC writer: %s", exc)

    wait_closed = getattr(writer, "wait_closed", None)
    if wait_closed is None or loop is None or loop.is_closed():
        return closed_ok

    budget = timeout
    if deadline_getter is not None:
        deadline = deadline_getter()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            budget = min(timeout, remaining)
    elif timeout <= 0:
        return False

    try:
        loop.run_until_complete(asyncio.wait_for(wait_closed(), budget))
    except Exception as exc:  # noqa: BLE001
        logging.debug("Discord IPC writer did not finish closing: %s", exc)
        return False
    return closed_ok


class _DeadlineWriter:
    """Forward writes only while the current shutdown deadline still allows it."""

    def __init__(self, raw_writer: Any, check: Callable[[], None]) -> None:
        self._raw = raw_writer
        self._check = check

    def write(self, data: Any) -> Any:
        self._check()
        return self._raw.write(data)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._raw, name)


class PypresenceConnection:
    """Bounded pypresence wrapper. Does not close the worker event loop."""

    def __init__(
        self,
        client_id: str,
        loop: asyncio.AbstractEventLoop,
        timeout: float = DEFAULT_IPC_TIMEOUT,
        presence_factory: Callable[..., Any] = Presence,
        ipc_path_resolver: Callable[[float], Optional[str]] = resolve_discord_ipc_path,
    ) -> None:
        self.client_id = str(client_id)
        self.loop = loop
        self.timeout = timeout
        self.presence_factory = presence_factory
        self.ipc_path_resolver = ipc_path_resolver
        self.rpc: Any = None
        self._deadline: Optional[float] = None
        self._deadline_getter: Optional[Callable[[], Optional[float]]] = None
        self._last_close_result: Optional[bool] = None

    def bind_shutdown_deadline(
        self, getter: Callable[[], Optional[float]]
    ) -> None:
        self._deadline_getter = getter

    def set_shutdown_deadline(self, deadline: Optional[float]) -> None:
        if self._deadline_getter is not None:
            return
        self._deadline = deadline

    def _current_deadline(self) -> Optional[float]:
        if self._deadline_getter is not None:
            return self._deadline_getter()
        return self._deadline

    def _require_write_budget(self) -> None:
        deadline = self._current_deadline()
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("Discord IPC shutdown deadline expired before write")

    def _snapshot_wait(self) -> Tuple[float, Optional[float]]:
        deadline = self._current_deadline()
        return remaining_timeout(self.timeout, deadline), deadline

    def connect(self) -> None:
        self.close()
        asyncio.set_event_loop(self.loop)
        self.rpc = self.presence_factory(
            self.client_id,
            loop=self.loop,
            connection_timeout=self.timeout,
            response_timeout=self.timeout,
        )
        try:
            self._snapshot_wait()
            ipc_path = self.ipc_path_resolver(self.timeout)
            if not ipc_path:
                raise DiscordNotFound()
            budget, _deadline = self._snapshot_wait()
            self.loop.run_until_complete(
                asyncio.wait_for(self._handshake(ipc_path), budget)
            )
        except Exception:
            self._last_close_result = self.close()
            raise

    async def _handshake(self, ipc_path: str) -> None:
        rpc = self.rpc
        await rpc.create_reader_writer(ipc_path)
        writer = getattr(rpc, "sock_writer", None)
        if writer is not None and not isinstance(writer, _DeadlineWriter):
            rpc.sock_writer = _DeadlineWriter(writer, self._require_write_budget)
        self._require_write_budget()
        rpc.send_data(0, {"v": 1, "client_id": rpc.client_id})
        timeout, deadline = self._snapshot_wait()
        payload = await read_ipc_frame(rpc.sock_reader, timeout, deadline)
        if payload.get("evt") == "ERROR":
            validate_command_response(payload)
        if "code" in payload:
            if payload.get("message") == "Invalid Client ID":
                raise InvalidID()
            raise DiscordError(payload["code"], payload["message"])

    def update(self, **activity: Any) -> None:
        if self.rpc is None:
            raise InvalidPipe()
        payload = Payload.set_activity(
            pid=os.getpid(),
            state=activity.get("state"),
            details=activity.get("details"),
            start=activity.get("start"),
            small_image=activity.get("small_image"),
            large_image=activity.get("large_image"),
        )
        self._send_and_read(1, payload)

    def clear(self) -> None:
        if self.rpc is None:
            raise InvalidPipe()
        payload = Payload.set_activity(os.getpid(), activity=None)
        self._send_and_read(1, payload)

    def _send_and_read(self, opcode: int, payload: Any) -> Dict[str, Any]:
        rpc = self.rpc
        data = payload.data if hasattr(payload, "data") else payload
        nonce = data.get("nonce") if isinstance(data, dict) else None
        cmd = data.get("cmd") if isinstance(data, dict) else None
        self._require_write_budget()
        rpc.send_data(opcode, payload)
        timeout, deadline = self._snapshot_wait()
        response = self.loop.run_until_complete(
            read_ipc_frame(rpc.sock_reader, timeout, deadline)
        )
        current = self._current_deadline()
        if current is not None and time.monotonic() >= current:
            raise TimeoutError("Discord IPC shutdown deadline expired before acknowledgement")
        return validate_command_response(response, nonce=nonce, cmd=cmd)

    def close(self) -> Optional[bool]:
        rpc = self.rpc
        self.rpc = None
        if rpc is None:
            result = True if self._last_close_result is None else self._last_close_result
            return result

        writer = getattr(rpc, "sock_writer", None)
        timeout, _deadline = self.timeout, self._current_deadline()
        result = close_stream_writer(
            writer,
            self.loop,
            timeout,
            deadline_getter=self._current_deadline,
        )
        try:
            rpc.sock_writer = None
            rpc.sock_reader = None
        except Exception:  # noqa: BLE001
            result = False
        # Presence.close() closes the event loop and skips sock_writer.close()
        # on Linux, so transport cleanup is handled above.
        self._last_close_result = result
        return result


class RpcWorker:
    """Owns the Discord connection and republishes the latest game snapshot."""

    def __init__(
        self,
        store: GameStateStore,
        client_id: str = CLIENT_ID,
        *,
        stop_event: Optional[threading.Event] = None,
        reconnect_interval: float = DEFAULT_RECONNECT_INTERVAL,
        refresh_interval: float = DEFAULT_REFRESH_INTERVAL,
        ipc_timeout: float = DEFAULT_IPC_TIMEOUT,
        min_publish_interval: float = DEFAULT_MIN_PUBLISH_INTERVAL,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
        connection_factory: Optional[Callable[[], RpcConnection]] = None,
        shutdown_probe: Optional[Callable[[], bool]] = None,
    ) -> None:
        self.store = store
        self.client_id = client_id
        self.stop_event = stop_event or threading.Event()
        self.reconnect_interval = reconnect_interval
        self.refresh_interval = refresh_interval
        self.ipc_timeout = ipc_timeout
        self.min_publish_interval = min_publish_interval
        self.shutdown_timeout = shutdown_timeout
        self.connection_factory = connection_factory
        self.shutdown_probe = shutdown_probe
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._connection: Optional[RpcConnection] = None
        self._connected = False
        self._presence_active = False
        self._clear_on_idle = False
        self._cleanup_obligation: Optional[int] = None
        self._cleanup_seq = 0
        self._last_published_revision = -1
        self._last_published_activity: Optional[Tuple[Any, ...]] = None
        self._last_publish_monotonic = 0.0
        self._last_connect_error_log = 0.0
        self._shutdown_incomplete = False
        self._shutdown_requested = False
        self._shutdown_deadline: Optional[float] = None
        self._admission = threading.Lock()
        self._publication_inflight = 0
        self._publication_gate: Optional[Callable[[], None]] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._shutdown_incomplete = False
        self._cleanup_obligation = None
        self._cleanup_seq = 0
        self._thread = threading.Thread(
            target=self.run,
            name="discord-rpc-worker",
            daemon=True,
        )
        self._thread.start()

    def _stop_requested(self) -> bool:
        if self._shutdown_requested or self.stop_event.is_set():
            return True
        probe = self.shutdown_probe
        return bool(probe()) if probe is not None else False

    def _read_shutdown_deadline(self) -> Optional[float]:
        with self._admission:
            return self._shutdown_deadline

    def _remaining_shutdown(self) -> Optional[float]:
        deadline = self._read_shutdown_deadline()
        if deadline is None:
            return None
        return max(0.0, deadline - time.monotonic())

    def _mark_shutdown_incomplete(self, phase: str) -> None:
        self._shutdown_incomplete = True
        logging.error("Discord RPC shutdown incomplete during %s.", phase)

    def _acquire_cleanup_obligation(self) -> None:
        if self._cleanup_obligation is None:
            self._cleanup_seq += 1
            self._cleanup_obligation = self._cleanup_seq

    def _satisfy_cleanup_obligation(self, generation: Optional[int]) -> None:
        if generation is not None and self._cleanup_obligation == generation:
            self._cleanup_obligation = None

    def _required_cleanup_connected(self) -> bool:
        return self._connected and (
            self._cleanup_obligation is not None or self._presence_active
        )

    def _report_outstanding_cleanup(self) -> None:
        if self._cleanup_obligation is not None:
            self._mark_shutdown_incomplete("required clear outstanding")

    def _admit_publication(self) -> bool:
        with self._admission:
            return not self._stop_requested()

    def _begin_publication(self) -> bool:
        gate = self._publication_gate
        if gate is not None:
            gate()
        with self._admission:
            if self._stop_requested():
                return False
            self._publication_inflight += 1
            return True

    def _end_publication(self) -> None:
        with self._admission:
            if self._publication_inflight:
                self._publication_inflight -= 1

    def stop(self, timeout: Optional[float] = None) -> bool:
        budget = self.shutdown_timeout if timeout is None else timeout
        candidate = time.monotonic() + max(0.0, budget)
        with self._admission:
            if self._shutdown_deadline is None or candidate < self._shutdown_deadline:
                self._shutdown_deadline = candidate
            self._shutdown_requested = True
            self.stop_event.set()
        self.store.wake()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            remaining = self._remaining_shutdown() or 0.0
            thread.join(remaining)
            if thread.is_alive():
                self._mark_shutdown_incomplete("worker join")
                logging.error(
                    "Discord RPC worker did not terminate within %.1f seconds.",
                    budget,
                )
                return False
        if self._shutdown_incomplete:
            return False
        return True

    def run(self) -> None:
        self._ensure_loop()
        try:
            while not self._stop_requested():
                try:
                    self._iterate()
                except Exception as exc:  # noqa: BLE001
                    logging.warning("Discord RPC worker recovered from error: %s", exc)
                    self._drop_connection()
                    self._wait(self.reconnect_interval)
        finally:
            try:
                self._shutdown_connection()
            except Exception as exc:  # noqa: BLE001
                self._mark_shutdown_incomplete("connection disposal")
                logging.debug("Discord RPC shutdown disposal failed: %s", exc)
            self._report_outstanding_cleanup()
            self._close_loop()

    def _iterate(self) -> None:
        if self._stop_requested():
            return

        state = self.store.snapshot()

        if not self._connected:
            if not self._try_connect():
                self._wait(self.reconnect_interval)
                return
            if self._stop_requested():
                return
            # Always publish the latest snapshot after a fresh connection.
            self._last_published_revision = -1
            self._last_published_activity = None
            state = self.store.snapshot()

        if not state.game_running:
            if (
                self._presence_active
                or self._clear_on_idle
                or self._cleanup_obligation is not None
            ):
                if not self._try_clear():
                    self._wait(self.reconnect_interval)
                    return
            self._wait_for_state_change(state.revision)
            return

        now = time.monotonic()
        activity = build_activity(state)
        fingerprint = activity_fingerprint(activity)
        state_changed = fingerprint != self._last_published_activity
        refresh_due = (now - self._last_publish_monotonic) >= self.refresh_interval
        if state_changed or refresh_due or not self._presence_active:
            if (
                self._presence_active
                and state_changed
                and (now - self._last_publish_monotonic) < self.min_publish_interval
            ):
                remaining = self.min_publish_interval - (now - self._last_publish_monotonic)
                self._wait(remaining)
                return
            if not self._admit_publication():
                return
            if not self._try_publish(self.store.snapshot()):
                self._wait(self.reconnect_interval)
                return
            return

        wait_for = min(
            self.refresh_interval - (now - self._last_publish_monotonic),
            self.refresh_interval,
        )
        self._wait_for_state_change(state.revision, timeout=max(wait_for, 0.05))

    def _try_connect(self) -> bool:
        self._drop_connection()
        connection: Optional[RpcConnection] = None
        try:
            connection = self._create_connection()
            binder = getattr(connection, "bind_shutdown_deadline", None)
            if callable(binder):
                binder(self._read_shutdown_deadline)
            connection.connect()
        except Exception as exc:  # noqa: BLE001
            close_result = getattr(connection, "_last_close_result", None)
            if self._stop_requested() and close_result is False:
                self._mark_shutdown_incomplete("failed connect cleanup")
            self._drop_connection()
            now = time.monotonic()
            if now - self._last_connect_error_log >= self.reconnect_interval:
                logging.info("Discord RPC unavailable (%s). Retrying.", exc)
                self._last_connect_error_log = now
            return False

        if self._stop_requested():
            try:
                close_result = connection.close()
                if close_result is False:
                    self._mark_shutdown_incomplete("connect shutdown close")
            except Exception as exc:  # noqa: BLE001
                self._mark_shutdown_incomplete("connect shutdown close")
                logging.debug("Failed to dispose Discord RPC connection: %s", exc)
            return False

        self._connection = connection
        self._connected = True
        self._presence_active = False
        self._clear_on_idle = True
        logging.info("Connected to Discord RPC.")
        return True

    def _try_publish(self, state: GameState) -> bool:
        if not self._admit_publication() or not state.game_running:
            return True
        activity = build_activity(state)
        try:
            assert self._connection is not None
            if not self._begin_publication():
                return True
            try:
                self._connection.update(**activity)
            finally:
                self._end_publication()
        except Exception as exc:  # noqa: BLE001
            logging.warning("Failed to publish Discord activity: %s", exc)
            self._drop_connection()
            return False

        first_publish = (
            not self._presence_active
            or activity_fingerprint(activity) != self._last_published_activity
        )
        self._presence_active = True
        self._acquire_cleanup_obligation()
        self._last_published_revision = state.revision
        self._last_published_activity = activity_fingerprint(activity)
        self._last_publish_monotonic = time.monotonic()
        log = logging.info if first_publish else logging.debug
        log(
            "Published Discord activity for session %s: %s | %s",
            state.session_id,
            activity.get("details"),
            activity.get("state"),
        )
        return True

    def _try_clear(self) -> bool:
        if self._stop_requested():
            return True
        generation = self._cleanup_obligation
        try:
            assert self._connection is not None
            self._connection.clear()
        except Exception as exc:  # noqa: BLE001
            logging.warning("Failed to clear Discord activity: %s", exc)
            self._drop_connection()
            return False

        self._satisfy_cleanup_obligation(generation)
        self._presence_active = False
        self._clear_on_idle = False
        self._last_published_revision = self.store.snapshot().revision
        self._last_published_activity = None
        logging.info("Cleared Discord Rich Presence.")
        return True

    def _create_connection(self) -> RpcConnection:
        if self.connection_factory is not None:
            return self.connection_factory()
        self._ensure_loop()
        assert self._loop is not None
        return PypresenceConnection(
            self.client_id,
            loop=self._loop,
            timeout=self.ipc_timeout,
        )

    def _drop_connection(self) -> None:
        connection = self._connection
        self._connection = None
        self._connected = False
        self._presence_active = False
        self._clear_on_idle = False
        if connection is None:
            return
        try:
            close_result = connection.close()
            if self._stop_requested() and close_result is False:
                self._mark_shutdown_incomplete("writer cleanup")
        except Exception as exc:  # noqa: BLE001
            if self._stop_requested():
                self._mark_shutdown_incomplete("writer cleanup")
            logging.debug("Failed to dispose Discord RPC connection: %s", exc)

    def _shutdown_connection(self) -> None:
        remaining = self._remaining_shutdown()
        try:
            if remaining is not None and remaining <= 0:
                if self._required_cleanup_connected() or self._cleanup_obligation is not None:
                    self._mark_shutdown_incomplete("shutdown clear skipped")
                return
            if self._required_cleanup_connected():
                generation = self._cleanup_obligation
                try:
                    assert self._connection is not None
                    self._connection.clear()
                except Exception as exc:  # noqa: BLE001
                    self._mark_shutdown_incomplete("shutdown clear")
                    logging.debug("Failed to clear Discord RPC during shutdown: %s", exc)
                else:
                    self._satisfy_cleanup_obligation(generation)
                    self._presence_active = False
                    self._clear_on_idle = False
        finally:
            self._drop_connection()

    def _ensure_loop(self) -> None:
        if self.connection_factory is not None:
            return
        if self._loop is None or self._loop.is_closed():
            self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)

    def _close_loop(self) -> None:
        loop = self._loop
        self._loop = None
        if loop is None or loop.is_closed():
            return
        try:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                remaining = self._remaining_shutdown()
                if remaining is not None and remaining <= 0:
                    self._mark_shutdown_incomplete("loop drain skipped")
                else:
                    cap = self.ipc_timeout if remaining is None else min(
                        self.ipc_timeout, remaining
                    )
                    _done, unfinished = loop.run_until_complete(
                        asyncio.wait(pending, timeout=cap)
                    )
                    if unfinished:
                        self._mark_shutdown_incomplete("loop drain")
        except Exception as exc:  # noqa: BLE001
            self._mark_shutdown_incomplete("loop drain")
            logging.debug("Failed to cancel RPC loop tasks: %s", exc)
        try:
            loop.close()
        except Exception as exc:  # noqa: BLE001
            self._mark_shutdown_incomplete("loop close")
            logging.debug("Failed to close RPC event loop: %s", exc)

    def _wait_for_state_change(
        self,
        revision: int,
        timeout: Optional[float] = None,
    ) -> None:
        wait_for = self.refresh_interval if timeout is None else timeout
        deadline = time.monotonic() + wait_for
        while time.monotonic() < deadline:
            if self._stop_requested():
                return
            remaining = deadline - time.monotonic()
            self.store.wait_for_change(
                revision,
                min(SHUTDOWN_POLL_INTERVAL, max(remaining, 0.0)),
                self.stop_event,
            )
            if self.store.snapshot().revision != revision:
                return

    def _wait(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._stop_requested():
                return
            remaining = deadline - time.monotonic()
            self.stop_event.wait(min(SHUTDOWN_POLL_INTERVAL, max(remaining, 0.0)))
