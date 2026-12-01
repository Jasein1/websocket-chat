"""Interactive CLI TCP client for the NDJSON chat server.

Supports:
  - Plain text messages (group broadcast)
  - /dm <user> <text>
  - /users
  - /ping (measures application RTT in ms)
  - /quit (polite FIN close)
  - /crash (abrupt RST close via SO_LINGER(1, 0))
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
import struct
import sys
import time
from typing import Optional

from tcp_chat.framing import MalformedFrameError, NDJSONDecoder, encode_frame


def force_tcp_rst(writer: asyncio.StreamWriter) -> None:
    """Abort the TCP connection immediately with an RST packet using SO_LINGER."""
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            # l_onoff=1, l_linger=0 -> close() sends RST instead of FIN
            sock.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_LINGER,
                struct.pack("ii", 1, 0),
            )
        except OSError:
            pass
    transport = writer.transport
    if transport is not None and hasattr(transport, "abort"):
        transport.abort()
    else:
        writer.close()


async def read_loop(reader: asyncio.StreamReader, stop_event: asyncio.Event) -> None:
    decoder = NDJSONDecoder()
    try:
        while not stop_event.is_set():
            chunk = await reader.read(4096)
            if chunk == b"":
                print("\n[System] Server closed the connection (FIN).")
                stop_event.set()
                break
            try:
                frames = decoder.feed(chunk)
            except MalformedFrameError as exc:
                print(f"\n[Error] Malformed frame from server: {exc}")
                continue

            for frame in frames:
                mtype = frame.get("type")
                if mtype == "welcome":
                    c = frame.get("client", {})
                    s = frame.get("server", {})
                    users = ", ".join(frame.get("users", []))
                    print(
                        f"\n[Connected] User={frame.get('username')} "
                        f"Local={c.get('ip')}:{c.get('port')} -> "
                        f"Server={s.get('ip')}:{s.get('port')}"
                    )
                    print(f"[Online] {users}")
                    for hist in frame.get("history", []):
                        print(f"  [{hist.get('from')}] {hist.get('text')}")
                elif mtype == "msg":
                    print(f"\n#{frame.get('seq')} [{frame.get('from')}]: {frame.get('text')}")
                elif mtype == "dm":
                    print(
                        f"\n[DM {frame.get('from')} -> {frame.get('to')}]: {frame.get('text')}"
                    )
                elif mtype == "joined":
                    print(f"\n--> {frame.get('username')} joined ({len(frame.get('users', []))} online)")
                elif mtype == "left":
                    print(
                        f"\n<-- {frame.get('username')} left (reason={frame.get('reason')})"
                    )
                elif mtype == "users":
                    print(f"\n[Users] {', '.join(frame.get('users', []))}")
                elif mtype == "pong":
                    sent_t = frame.get("t")
                    if isinstance(sent_t, (int, float)):
                        rtt_ms = (time.perf_counter() * 1000.0) - float(sent_t)
                        print(f"\n[Pong] RTT = {rtt_ms:.2f} ms")
                    else:
                        print(f"\n[Pong] {frame}")
                elif mtype == "error":
                    print(f"\n[Server Error:{frame.get('code')}] {frame.get('message')}")
                else:
                    print(f"\n[Frame] {frame}")
    except (ConnectionResetError, BrokenPipeError):
        print("\n[System] Connection reset by peer (RST).")
        stop_event.set()
    except asyncio.CancelledError:
        pass


async def input_loop(
    writer: asyncio.StreamWriter,
    stop_event: asyncio.Event,
) -> None:
    loop = asyncio.get_running_loop()
    print(
        "Commands: text=group msg | /dm <user> <text> | /users | /ping | /quit (FIN) | /crash (RST)"
    )
    while not stop_event.is_set():
        line: Optional[str] = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:
            # EOF on stdin -> polite close
            writer.write(encode_frame({"type": "bye"}))
            await writer.drain()
            stop_event.set()
            break

        text = line.strip()
        if not text:
            continue

        if text == "/quit":
            writer.write(encode_frame({"type": "bye"}))
            await writer.drain()
            stop_event.set()
            break

        if text == "/crash":
            print("[Client] Aborting socket with SO_LINGER(1, 0) -> RST...")
            force_tcp_rst(writer)
            stop_event.set()
            return

        if text == "/users":
            writer.write(encode_frame({"type": "list"}))
            await writer.drain()
            continue

        if text == "/ping":
            writer.write(encode_frame({"type": "ping", "t": round(time.perf_counter() * 1000.0, 3)}))
            await writer.drain()
            continue

        if text.startswith("/dm "):
            parts = text.split(" ", 2)
            if len(parts) < 3 or not parts[2].strip():
                print("[Usage] /dm <username> <message>")
                continue
            writer.write(encode_frame({"type": "dm", "to": parts[1], "text": parts[2]}))
            await writer.drain()
            continue

        writer.write(encode_frame({"type": "msg", "text": text}))
        await writer.drain()


async def run_client(host: str, port: int, name: str) -> None:
    reader, writer = await asyncio.open_connection(host, port)
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    writer.write(encode_frame({"type": "hello", "username": name}))
    await writer.drain()

    stop_event = asyncio.Event()
    reader_task = asyncio.create_task(read_loop(reader, stop_event))
    input_task = asyncio.create_task(input_loop(writer, stop_event))

    await stop_event.wait()
    input_task.cancel()
    reader_task.cancel()
    await asyncio.gather(reader_task, input_task, return_exceptions=True)

    if not writer.is_closing():
        try:
            writer.close()
            await writer.wait_closed()
        except OSError:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="CLI TCP Chat Client (NDJSON)")
    parser.add_argument("--host", default=os.environ.get("TCP_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("TCP_PORT", "5000")))
    parser.add_argument("--name", required=True, help="Username (2-20 chars: A-Za-z0-9_-)")
    args = parser.parse_args()

    try:
        asyncio.run(run_client(args.host, args.port, args.name))
    except ConnectionRefusedError:
        print(f"[Error] ECONNREFUSED: nothing listening on {args.host}:{args.port}")
        sys.exit(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
