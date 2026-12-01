"""Raw TCP multi-user NDJSON chat server (asyncio.start_server)."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import os
import signal
import socket
from typing import Any, Deque, Dict, List, Optional, Tuple

from tcp_chat.framing import (
    FrameTooLargeError,
    MalformedFrameError,
    NDJSONDecoder,
    encode_frame,
    validate_text,
    validate_username,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("tcp_chat.server")

DEFAULT_TCP_HOST = os.environ.get("TCP_HOST", "0.0.0.0")
DEFAULT_TCP_PORT = int(os.environ.get("TCP_PORT", "5000"))
IDLE_TIMEOUT_SECONDS = float(os.environ.get("TCP_IDLE_TIMEOUT", "300"))
MAX_ERRORS_PER_CLIENT = 10
HISTORY_LIMIT = 50


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def configure_tcp_socket(sock: Optional[socket.socket]) -> None:
    """Enable TCP_NODELAY and ~30s TCP keep-alive on an accepted socket."""
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30)
        if hasattr(socket, "TCP_KEEPINTVL"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
        if hasattr(socket, "TCP_KEEPCNT"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
        if hasattr(socket, "SIO_KEEPALIVE_VALS") and hasattr(sock, "ioctl"):
            # Windows: (onoff=1, keepalivetime_ms=30000, keepaliveinterval_ms=10000)
            sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 30_000, 10_000))
    except OSError:
        pass


@dataclass(eq=False)
class ClientSession:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    client_addr: Tuple[str, int]
    server_addr: Tuple[str, int]
    decoder: NDJSONDecoder = field(default_factory=NDJSONDecoder)
    username: Optional[str] = None
    error_count: int = 0
    closed: bool = False


class TCPChatServer:
    """Multi-user raw TCP chat server using NDJSON framing."""

    def __init__(
        self,
        host: str = DEFAULT_TCP_HOST,
        port: int = DEFAULT_TCP_PORT,
        idle_timeout: float = IDLE_TIMEOUT_SECONDS,
    ) -> None:
        self.host = host
        self.port = port
        self.idle_timeout = idle_timeout
        self.server: Optional[asyncio.AbstractServer] = None
        self.sessions: set[ClientSession] = set()
        self.users: Dict[str, ClientSession] = {}  # lowercase username -> session
        self.history: Deque[Dict[str, Any]] = deque(maxlen=HISTORY_LIMIT)
        self.seq: int = 0
        self._shutting_down = False

    @property
    def bound_port(self) -> int:
        if self.server and self.server.sockets:
            return int(self.server.sockets[0].getsockname()[1])
        return self.port

    def online_usernames(self) -> List[str]:
        return [s.username for s in self.users.values() if s.username]

    async def start(self) -> None:
        self.server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
            reuse_address=True,
        )
        addrs = ", ".join(str(s.getsockname()) for s in self.server.sockets)
        logger.info("tcp_server_listening addrs=%s", addrs)

    async def serve_forever(self) -> None:
        if self.server is None:
            await self.start()
        assert self.server is not None
        async with self.server:
            await self.server.serve_forever()

    async def shutdown(self) -> None:
        if self._shutting_down:
            return
        self._shutting_down = True
        logger.info("tcp_server_shutting_down active_clients=%d", len(self.sessions))

        notice = {
            "type": "error",
            "code": "server_shutdown",
            "message": "Server is shutting down.",
        }
        for session in list(self.sessions):
            await self._send(session, notice)
            await self._close_writer(session)

        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        logger.info("tcp_server_stopped")

    async def _send(self, session: ClientSession, payload: Dict[str, Any]) -> None:
        if session.closed or session.writer.is_closing():
            return
        try:
            session.writer.write(encode_frame(payload))
            await session.writer.drain()
        except (ConnectionError, OSError):
            pass

    async def _send_error(
        self,
        session: ClientSession,
        code: str,
        message: str,
        *,
        count_error: bool = True,
    ) -> bool:
        """Send an error frame. Returns True if error limit was reached."""
        await self._send(session, {"type": "error", "code": code, "message": message})
        if count_error:
            session.error_count += 1
            logger.warning(
                "client_error peer=%s user=%s code=%s count=%d",
                session.client_addr,
                session.username or "-",
                code,
                session.error_count,
            )
            if session.error_count >= MAX_ERRORS_PER_CLIENT:
                return True
        return False

    async def _broadcast(
        self,
        payload: Dict[str, Any],
        *,
        exclude: Optional[ClientSession] = None,
    ) -> None:
        for session in list(self.users.values()):
            if session is exclude:
                continue
            await self._send(session, payload)

    async def _close_writer(self, session: ClientSession) -> None:
        if session.writer.is_closing():
            return
        try:
            session.writer.close()
            await session.writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        sock = writer.get_extra_info("socket")
        configure_tcp_socket(sock)

        peername = writer.get_extra_info("peername") or ("unknown", 0)
        sockname = writer.get_extra_info("sockname") or (self.host, self.bound_port)
        session = ClientSession(
            reader=reader,
            writer=writer,
            client_addr=(str(peername[0]), int(peername[1])),
            server_addr=(str(sockname[0]), int(sockname[1])),
        )
        self.sessions.add(session)
        logger.info(
            "connection_accepted client=%s:%d server=%s:%d",
            session.client_addr[0],
            session.client_addr[1],
            session.server_addr[0],
            session.server_addr[1],
        )

        close_reason = "unknown"
        try:
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        reader.read(4096),
                        timeout=self.idle_timeout,
                    )
                except asyncio.TimeoutError:
                    close_reason = "idle_timeout"
                    logger.info(
                        "idle_timeout client=%s user=%s",
                        session.client_addr,
                        session.username or "-",
                    )
                    await self._send(
                        session,
                        {
                            "type": "error",
                            "code": "idle_timeout",
                            "message": "Disconnected due to inactivity.",
                        },
                    )
                    break

                if chunk == b"":
                    close_reason = "peer_fin"
                    logger.info(
                        "peer_fin_received client=%s user=%s",
                        session.client_addr,
                        session.username or "-",
                    )
                    break

                try:
                    frames = session.decoder.feed(chunk)
                except FrameTooLargeError as exc:
                    close_reason = "frame_too_large"
                    await self._send_error(
                        session, "frame_too_large", str(exc), count_error=False
                    )
                    break
                except MalformedFrameError as exc:
                    if await self._send_error(session, "malformed", str(exc)):
                        close_reason = "error_limit"
                        break
                    continue

                should_close = False
                for frame in frames:
                    try:
                        result = await self._dispatch_frame(session, frame)
                    except Exception as exc:  # Defensive isolation per client
                        logger.exception(
                            "dispatch_exception client=%s user=%s err=%s",
                            session.client_addr,
                            session.username or "-",
                            exc,
                        )
                        if await self._send_error(
                            session, "internal_error", "Failed to process message."
                        ):
                            close_reason = "error_limit"
                            should_close = True
                            break
                        continue

                    if result == "bye":
                        close_reason = "bye"
                        should_close = True
                        break
                    if result == "error_limit":
                        close_reason = "error_limit"
                        should_close = True
                        break

                if should_close:
                    break

        except (ConnectionResetError, BrokenPipeError) as exc:
            close_reason = "connection_reset"
            logger.warning(
                "connection_reset client=%s user=%s err=%s",
                session.client_addr,
                session.username or "-",
                exc,
            )
        except OSError as exc:
            close_reason = "socket_error"
            logger.warning(
                "socket_error client=%s user=%s err=%s",
                session.client_addr,
                session.username or "-",
                exc,
            )
        except asyncio.CancelledError:
            close_reason = "server_shutdown"
        finally:
            await self._cleanup_session(session, close_reason)

    async def _cleanup_session(self, session: ClientSession, reason: str) -> None:
        if session.closed:
            return
        session.closed = True
        self.sessions.discard(session)

        removed_user = session.username
        if removed_user:
            key = removed_user.lower()
            if self.users.get(key) is session:
                del self.users[key]

        await self._close_writer(session)

        logger.info(
            "connection_closed client=%s user=%s reason=%s",
            session.client_addr,
            removed_user or "-",
            reason,
        )

        if removed_user and not self._shutting_down:
            await self._broadcast(
                {
                    "type": "left",
                    "username": removed_user,
                    "reason": reason,
                    "users": self.online_usernames(),
                    "ts": utc_now_iso(),
                }
            )

    async def _dispatch_frame(
        self, session: ClientSession, frame: Dict[str, Any]
    ) -> Optional[str]:
        msg_type = frame.get("type")

        if msg_type == "ping":
            await self._send(session, {"type": "pong", "t": frame.get("t")})
            return None

        if msg_type == "bye":
            return "bye"

        if msg_type == "hello":
            if session.username is not None:
                if await self._send_error(
                    session, "already_identified", "Already identified on this connection."
                ):
                    return "error_limit"
                return None

            candidate = frame.get("username")
            if not validate_username(candidate):
                if await self._send_error(
                    session,
                    "invalid_username",
                    "Username must be 2-20 characters: letters, numbers, _ or -.",
                ):
                    return "error_limit"
                return None

            key = candidate.lower()
            if key in self.users:
                if await self._send_error(
                    session,
                    "username_taken",
                    f"Username '{candidate}' is already in use.",
                ):
                    return "error_limit"
                return None

            session.username = candidate
            self.users[key] = session
            logger.info("user_identified user=%s client=%s", candidate, session.client_addr)

            await self._send(
                session,
                {
                    "type": "welcome",
                    "username": candidate,
                    "client": {
                        "ip": session.client_addr[0],
                        "port": session.client_addr[1],
                    },
                    "server": {
                        "ip": session.server_addr[0],
                        "port": session.server_addr[1],
                    },
                    "users": self.online_usernames(),
                    "history": list(self.history),
                },
            )
            await self._broadcast(
                {
                    "type": "joined",
                    "username": candidate,
                    "users": self.online_usernames(),
                    "ts": utc_now_iso(),
                },
                exclude=session,
            )
            return None

        if session.username is None:
            if await self._send_error(
                session,
                "not_identified",
                "Send {\"type\":\"hello\",\"username\":\"...\"} first.",
            ):
                return "error_limit"
            return None

        if msg_type == "list":
            await self._send(session, {"type": "users", "users": self.online_usernames()})
            return None

        if msg_type == "msg":
            ok, text = validate_text(frame.get("text"))
            if not ok:
                if await self._send_error(
                    session,
                    "invalid_text",
                    "Message text must be 1-1000 non-whitespace characters.",
                ):
                    return "error_limit"
                return None

            self.seq += 1
            payload = {
                "type": "msg",
                "seq": self.seq,
                "from": session.username,
                "text": text,
                "ts": utc_now_iso(),
            }
            self.history.append(payload)
            await self._broadcast(payload)
            return None

        if msg_type == "dm":
            target = frame.get("to")
            ok, text = validate_text(frame.get("text"))
            if not isinstance(target, str) or not target.strip():
                if await self._send_error(
                    session, "invalid_target", "DM requires a 'to' username."
                ):
                    return "error_limit"
                return None
            if not ok:
                if await self._send_error(
                    session,
                    "invalid_text",
                    "Message text must be 1-1000 non-whitespace characters.",
                ):
                    return "error_limit"
                return None

            target_session = self.users.get(target.lower())
            if target_session is None:
                if await self._send_error(
                    session,
                    "recipient_offline",
                    f"User '{target}' is not online.",
                    count_error=False,
                ):
                    return "error_limit"
                return None

            self.seq += 1
            payload = {
                "type": "dm",
                "seq": self.seq,
                "from": session.username,
                "to": target_session.username,
                "text": text,
                "ts": utc_now_iso(),
            }
            await self._send(target_session, payload)
            if target_session is not session:
                await self._send(session, payload)
            return None

        if await self._send_error(
            session, "unknown_type", f"Unknown message type: {msg_type!r}"
        ):
            return "error_limit"
        return None


async def run_server() -> None:
    server = TCPChatServer()
    await server.start()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # Windows event loops do not support add_signal_handler for SIGTERM/SIGINT
            signal.signal(sig, lambda *_: stop_event.set())

    try:
        await stop_event.wait()
    finally:
        await server.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(run_server())
    except KeyboardInterrupt:
        pass
