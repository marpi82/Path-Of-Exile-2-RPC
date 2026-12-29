"""Byte-oriented Client.txt tailing with rotation and truncation recovery."""

from __future__ import annotations

import os
from pathlib import Path
from typing import List, Optional, Tuple

from gameplay import split_complete_records


HEAD_BYTES = 64
TAIL_BYTES = 16
CONSUMED_WINDOW = 64


class LogTailer:
    """Follow a log file using complete records and continuity checks."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._handle = None
        self._inode: Optional[int] = None
        self._offset = 0
        self._size = 0
        self._head = b""
        self._tail = b""
        self._consumed = b""
        self._buffer = b""

    def close(self) -> None:
        handle = self._handle
        self._handle = None
        self._inode = None
        self._offset = 0
        self._size = 0
        self._head = b""
        self._tail = b""
        self._consumed = b""
        self._buffer = b""
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass

    def open(self) -> None:
        self.close()
        self._handle = self.path.open("rb")
        stat = os.fstat(self._handle.fileno())
        self._inode = stat.st_ino
        self._offset = 0
        self._size = 0
        self._head = b""
        self._tail = b""
        self._consumed = b""
        self._buffer = b""

    def read_records(self) -> Tuple[List[str], bool]:
        """Return complete records and whether the file lost continuity."""
        discontinuity = False
        try:
            path_stat = self.path.stat()
        except FileNotFoundError:
            self.close()
            return [], True

        if self._handle is None:
            self.open()
            discontinuity = True
            path_stat = self.path.stat()
        else:
            handle_stat = os.fstat(self._handle.fileno())
            if path_stat.st_ino != self._inode or handle_stat.st_ino != path_stat.st_ino:
                discontinuity = True
                self.open()
                path_stat = self.path.stat()
            elif self._lost_continuity(path_stat.st_size):
                discontinuity = True
                self._handle.seek(0)
                self._offset = 0
                self._buffer = b""

        assert self._handle is not None
        chunk = self._handle.read()
        self._offset = self._handle.tell()
        self._remember_continuity(path_stat.st_size)
        lines, self._buffer = split_complete_records(self._buffer + chunk)
        return lines, discontinuity

    def _lost_continuity(self, size: int) -> bool:
        if size < self._offset or size < self._size:
            return True
        head = self._read_at(0, min(HEAD_BYTES, size))
        if self._head:
            if size > self._size:
                if not head.startswith(self._head) and head != self._head:
                    return True
            elif head != self._head:
                return True
        if self._offset > 0 and self._consumed:
            start = max(0, self._offset - len(self._consumed))
            current_consumed = self._read_at(start, len(self._consumed))
            if current_consumed != self._consumed:
                return True
        if self._size >= TAIL_BYTES:
            current_old_tail = self._read_at(self._size - TAIL_BYTES, TAIL_BYTES)
            if current_old_tail != self._tail:
                return True
        elif self._size > 0:
            current_old_tail = self._read_at(0, self._size)
            if current_old_tail != self._tail:
                return True
        return False

    def _remember_continuity(self, size: int) -> None:
        self._size = size
        self._head = self._read_at(0, min(HEAD_BYTES, size))
        if size >= TAIL_BYTES:
            self._tail = self._read_at(size - TAIL_BYTES, TAIL_BYTES)
        else:
            self._tail = self._read_at(0, size)
        window = min(CONSUMED_WINDOW, self._offset)
        self._consumed = self._read_at(max(0, self._offset - window), window)

    def _read_at(self, offset: int, size: int) -> bytes:
        assert self._handle is not None
        if size <= 0:
            return b""
        position = self._handle.tell()
        self._handle.seek(offset)
        data = self._handle.read(size)
        self._handle.seek(position)
        return data
