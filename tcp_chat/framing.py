"""Newline-delimited JSON (NDJSON) framing decoder and input validation."""

from __future__ import annotations

import codecs
import json
import re
from typing import Any, Dict, List, Tuple

MAX_LINE_BYTES: int = 16 * 1024  # 16 KiB per frame
MAX_TEXT_LENGTH: int = 1000
USERNAME_RE = re.compile(r"^[A-Za-z0-9_-]{2,20}$")


class FrameTooLargeError(Exception):
    """Raised when an incoming frame exceeds MAX_LINE_BYTES."""


class MalformedFrameError(Exception):
    """Raised when a frame is not valid UTF-8 or not a JSON object."""


def encode_frame(payload: Dict[str, Any]) -> bytes:
    """Serialize a dict as a single NDJSON line ending in LF."""
    return (json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")


def validate_username(username: Any) -> bool:
    """Return True if username matches ^[A-Za-z0-9_-]{2,20}$."""
    return isinstance(username, str) and bool(USERNAME_RE.match(username))


def validate_text(text: Any) -> Tuple[bool, str]:
    """Validate chat text (1..1000 chars, non-whitespace). Returns (ok, cleaned)."""
    if not isinstance(text, str):
        return False, ""
    if not text.strip() or len(text) > MAX_TEXT_LENGTH:
        return False, ""
    return True, text


class NDJSONDecoder:
    """Incremental UTF-8 + NDJSON framing decoder for TCP byte streams.

    Handles:
    - Messages split across multiple TCP reads (e.g., 1 byte at a time)
    - Multiple messages combined in a single TCP read
    - Multi-byte UTF-8 characters (e.g., emojis) split across TCP reads
    - CRLF (\\r\\n) from netcat/telnet as well as LF (\\n)
    - Oversize frames (> 16 KiB)
    """

    def __init__(self, max_line_bytes: int = MAX_LINE_BYTES) -> None:
        self.max_line_bytes = max_line_bytes
        self._utf8 = codecs.getincrementaldecoder("utf-8")("strict")
        self._buffer: str = ""
        self._pending_bytes: int = 0

    def feed(self, chunk: bytes) -> List[Dict[str, Any]]:
        """Feed raw TCP bytes and return a list of parsed JSON object frames.

        Raises FrameTooLargeError if the current incomplete line exceeds max_line_bytes.
        Raises MalformedFrameError if UTF-8 decoding or JSON parsing fails.
        Note: if one line in a multi-line chunk is malformed, previously parsed valid
        frames in the same chunk are not silently lost if the caller handles per-line;
        to keep framing simple and deterministic, each line is yielded or raises.
        """
        if not chunk:
            return []

        try:
            decoded = self._utf8.decode(chunk, final=False)
        except UnicodeDecodeError as exc:
            self.reset()
            raise MalformedFrameError(f"Invalid UTF-8 sequence: {exc}") from exc

        self._buffer += decoded
        self._pending_bytes += len(chunk)

        if "\n" not in self._buffer and self._pending_bytes > self.max_line_bytes:
            self.reset()
            raise FrameTooLargeError(f"Frame exceeds {self.max_line_bytes} bytes")

        frames: List[Dict[str, Any]] = []
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            if len(line.encode("utf-8")) > self.max_line_bytes:
                self.reset()
                raise FrameTooLargeError(f"Frame exceeds {self.max_line_bytes} bytes")

            cleaned = line.rstrip("\r")
            if not cleaned:
                continue

            try:
                obj = json.loads(cleaned)
            except json.JSONDecodeError as exc:
                self._pending_bytes = len(self._buffer.encode("utf-8"))
                raise MalformedFrameError(f"Invalid JSON: {exc}") from exc

            if not isinstance(obj, dict):
                self._pending_bytes = len(self._buffer.encode("utf-8"))
                raise MalformedFrameError("JSON frame must be an object")

            frames.append(obj)

        self._pending_bytes = len(self._buffer.encode("utf-8"))
        if self._pending_bytes > self.max_line_bytes:
            self.reset()
            raise FrameTooLargeError(f"Frame exceeds {self.max_line_bytes} bytes")

        return frames

    def reset(self) -> None:
        """Clear internal decoder state."""
        self._utf8.reset()
        self._buffer = ""
        self._pending_bytes = 0
