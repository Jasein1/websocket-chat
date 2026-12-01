from __future__ import annotations
import asyncio
from contextlib import asynccontextmanager
import json
import os
import base64
import binascii
from typing import Dict, List, Optional, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from starlette.requests import Request
from starlette.responses import Response
from tcp_chat.framing import NDJSONDecoder, encode_frame
from tcp_chat.server import TCPChatServer
from udp_test_api import router as udp_test_router


TCP_HOST = os.environ.get("TCP_GATEWAY_HOST", "127.0.0.1")
TCP_PORT = int(os.environ.get("TCP_PORT", "5000"))
WS_PING_INTERVAL = 10.0
tcp_server = TCPChatServer(host=TCP_HOST, port=TCP_PORT)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await tcp_server.start()
    try:
        yield
    finally:
        await tcp_server.shutdown()


app: FastAPI = FastAPI(lifespan=lifespan)
templates: Jinja2Templates = Jinja2Templates(directory="templates")
app.include_router(udp_test_router)


class ChatRoomManager:
    def __init__(self) -> None:
        self.active_connections: Dict[WebSocket, str] = {}
        self.voice_calls: Dict[tuple[str, str], Dict[str, Any]] = {}

    async def connect(self, websocket: WebSocket, username: str) -> None:
        await websocket.accept()
        self.active_connections[websocket] = username
        await self.broadcast({
            "type": "system",
            "target": "all",
            "sender": "System",
            "text": f"{username} joined the server.",
            "event": "join"
        })
        await self.broadcast_user_list()

    def disconnect(self, websocket: WebSocket) -> str:
        username: str = self.active_connections.pop(websocket, "Unknown User")
        return username

    def get_socket_by_username(self, username: str) -> Optional[WebSocket]:
        for ws, user in self.active_connections.items():
            if user == username:
                return ws
        return None

    @staticmethod
    def voice_call_key(first: str, second: str) -> tuple[str, str]:
        return tuple(sorted((first, second)))

    async def send_personal_message(self, message: Dict[str, Any], websocket: WebSocket) -> None:
        try:
            await websocket.send_text(json.dumps(message))
        except Exception:
            pass

    async def broadcast(self, message: Dict[str, Any]) -> None:
        payload: str = json.dumps(message)
        dead_connections: List[WebSocket] = []
        for connection in list(self.active_connections.keys()):
            try:
                await connection.send_text(payload)
            except Exception:
                dead_connections.append(connection)

        for dead in dead_connections:
            self.disconnect(dead)

    async def broadcast_user_list(self) -> None:
        users: List[str] = list(self.active_connections.values())
        payload: str = json.dumps({"type": "userlist", "users": users})
        for connection in list(self.active_connections.keys()):
            try:
                await connection.send_text(payload)
            except Exception:
                pass


manager: ChatRoomManager = ChatRoomManager()


def get_ice_servers() -> List[Dict[str, Any]]:
    rtc_ice_servers: List[Dict[str, Any]] = [
        {"urls": "stun:stun.l.google.com:19302"},
        {"urls": "stun:stun1.l.google.com:19302"},
        {"urls": "stun:stun2.l.google.com:19302"},
        {"urls": "stun:stun.cloudflare.com:3478"},
        {"urls": "stun:stun.relay.metered.ca:80"},
    ]
    turn_urls = os.environ.get("TURN_URLS", "").strip()
    if turn_urls:
        turn_entry: Dict[str, Any] = {
            "urls": [u.strip() for u in turn_urls.split(",") if u.strip()],
        }
        if os.environ.get("TURN_USERNAME"):
            turn_entry["username"] = os.environ["TURN_USERNAME"]
        if os.environ.get("TURN_CREDENTIAL"):
            turn_entry["credential"] = os.environ["TURN_CREDENTIAL"]
        rtc_ice_servers.append(turn_entry)

    configured_ice_servers = os.environ.get("RTC_ICE_SERVERS", "").strip()
    if configured_ice_servers:
        parsed_ice_servers = json.loads(configured_ice_servers)
        if not isinstance(parsed_ice_servers, list) or not all(
            isinstance(server, dict) for server in parsed_ice_servers
        ):
            raise ValueError("RTC_ICE_SERVERS must be a JSON array of ICE server objects")
        rtc_ice_servers.extend(parsed_ice_servers)
    return rtc_ice_servers


@app.get("/health")
async def health() -> JSONResponse:
    return JSONResponse({"status": "ok", "tcp_port": tcp_server.bound_port})


@app.get("/ice")
async def ice_config() -> JSONResponse:
    return JSONResponse({"iceServers": get_ice_servers()})


@app.get("/", response_class=HTMLResponse)
async def get(request: Request) -> Response:
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={"rtc_ice_servers": get_ice_servers()},
    )


async def _tcp_to_ws_relay(
    tcp_reader: asyncio.StreamReader,
    websocket: WebSocket,
    username: str,
) -> None:
    decoder = NDJSONDecoder()
    while True:
        chunk = await tcp_reader.read(4096)
        if chunk == b"":
            break
        for frame in decoder.feed(chunk):
            ftype = frame.get("type")
            if ftype == "msg":
                await manager.send_personal_message(
                    {
                        "type": "message",
                        "sender": frame.get("from", ""),
                        "target": "all",
                        "kind": "text",
                        "content": frame.get("text", ""),
                        "seq": frame.get("seq"),
                        "ts": frame.get("ts"),
                    },
                    websocket,
                )
            elif ftype == "dm":
                await manager.send_personal_message(
                    {
                        "type": "message",
                        "sender": frame.get("from", ""),
                        "target": frame.get("to", ""),
                        "kind": "text",
                        "content": frame.get("text", ""),
                        "seq": frame.get("seq"),
                        "ts": frame.get("ts"),
                    },
                    websocket,
                )
            elif ftype == "joined":
                await manager.send_personal_message(
                    {
                        "type": "system",
                        "target": "all",
                        "sender": "System",
                        "text": f"{frame.get('username')} joined the server.",
                        "event": "join",
                    },
                    websocket,
                )
                await manager.send_personal_message(
                    {"type": "userlist", "users": frame.get("users", [])},
                    websocket,
                )
            elif ftype == "left":
                await manager.send_personal_message(
                    {
                        "type": "system",
                        "target": "all",
                        "sender": "System",
                        "text": f"{frame.get('username')} left the server ({frame.get('reason', 'left')}).",
                        "event": "leave",
                    },
                    websocket,
                )
                await manager.send_personal_message(
                    {"type": "userlist", "users": frame.get("users", [])},
                    websocket,
                )
            elif ftype == "users":
                await manager.send_personal_message(
                    {"type": "userlist", "users": frame.get("users", [])},
                    websocket,
                )
            elif ftype == "error":
                await manager.send_personal_message(
                    {
                        "type": "system",
                        "target": "all",
                        "sender": "System",
                        "text": f"[{frame.get('code')}] {frame.get('message')}",
                        "event": "error",
                    },
                    websocket,
                )


async def _ws_ping_loop(websocket: WebSocket) -> None:
    try:
        while True:
            await asyncio.sleep(WS_PING_INTERVAL)
            await websocket.send_text('{"type":"ws-ping"}')
    except Exception:
        try:
            await websocket.close()
        except Exception:
            pass


@app.websocket("/ws/{username}")
async def websocket_endpoint(websocket: WebSocket, username: str) -> None:
    await websocket.accept()
    tcp_reader, tcp_writer = await asyncio.open_connection(
        "127.0.0.1", tcp_server.bound_port
    )
    tcp_writer.write(encode_frame({"type": "hello", "username": username}))
    await tcp_writer.drain()

    hello_line = await asyncio.wait_for(tcp_reader.readline(), timeout=5.0)
    hello_resp = json.loads(hello_line.decode("utf-8")) if hello_line else {}
    if hello_resp.get("type") != "welcome":
        await manager.send_personal_message(
            {
                "type": "system",
                "target": "all",
                "sender": "System",
                "text": hello_resp.get("message", "Unable to join TCP server."),
                "event": "error",
            },
            websocket,
        )
        tcp_writer.close()
        await tcp_writer.wait_closed()
        await websocket.close(code=1008)
        return

    manager.active_connections[websocket] = username
    await manager.send_personal_message(
        {"type": "userlist", "users": hello_resp.get("users", [])},
        websocket,
    )
    await manager.send_personal_message(
        {
            "type": "system",
            "target": "all",
            "sender": "System",
            "text": f"Connected as {username} via TCP gateway (port {tcp_server.bound_port}).",
            "event": "join",
        },
        websocket,
    )

    relay_task = asyncio.create_task(_tcp_to_ws_relay(tcp_reader, websocket, username))
    ping_task = asyncio.create_task(_ws_ping_loop(websocket))

    try:
        while True:
            raw_data: str = await websocket.receive_text()

            try:
                data: Dict[str, Any] = json.loads(raw_data)
            except (json.JSONDecodeError, TypeError):
                data = {
                    "type": "message",
                    "target": "all",
                    "content": raw_data,
                    "kind": "text"
                }

            event_type: Optional[str] = data.get("type")

            if event_type == "voice-call":
                target = data.get("target")
                action = data.get("action")
                if (
                    not isinstance(target, str)
                    or not target
                    or target == username
                    or action not in {"invite", "accept", "decline", "hangup", "fallback-tcp"}
                ):
                    await manager.send_personal_message(
                        {"type": "voice-call-error", "error": "Invalid voice call request"},
                        websocket,
                    )
                    continue
                target_ws = manager.get_socket_by_username(target)
                if target_ws is None:
                    await manager.send_personal_message(
                        {"type": "voice-call-error", "error": f"{target} is not connected"},
                        websocket,
                    )
                    continue

                call_key = manager.voice_call_key(username, target)
                call = manager.voice_calls.get(call_key)
                if action == "invite":
                    # Prune stale unaccepted invites or calls whose peers disconnected
                    for existing_key, existing_call in list(manager.voice_calls.items()):
                        if (
                            manager.get_socket_by_username(existing_key[0]) is None
                            or manager.get_socket_by_username(existing_key[1]) is None
                            or (not existing_call.get("accepted") and existing_call.get("caller") == username)
                        ):
                            manager.voice_calls.pop(existing_key, None)
                    call = manager.voice_calls.get(call_key)
                    if call is not None or any(
                        username in key or target in key for key in manager.voice_calls
                    ):
                        await manager.send_personal_message(
                            {"type": "voice-call-error", "error": "One of these users is already in a call"},
                            websocket,
                        )
                        continue
                    protocol = data.get("protocol", "tcp")
                    if protocol not in ("tcp", "webrtc"):
                        protocol = "tcp"
                    manager.voice_calls[call_key] = {
                        "caller": username,
                        "accepted": False,
                        "protocol": protocol,
                    }
                elif action == "accept":
                    if call is None or call["caller"] == username or call["accepted"]:
                        await manager.send_personal_message(
                            {"type": "voice-call-error", "error": "There is no pending call to accept"},
                            websocket,
                        )
                        continue
                    call["accepted"] = True
                    await manager.send_personal_message(
                        {
                            "type": "voice-call",
                            "action": "accepted",
                            "sender": username,
                            "protocol": call.get("protocol", "tcp"),
                        },
                        manager.get_socket_by_username(call["caller"]),
                    )
                    continue
                elif action == "decline":
                    if call is None or call["caller"] == username or call["accepted"]:
                        await manager.send_personal_message(
                            {"type": "voice-call-error", "error": "There is no pending call to decline"},
                            websocket,
                        )
                        continue
                    manager.voice_calls.pop(call_key, None)
                elif action == "hangup":
                    if call is None:
                        continue
                    manager.voice_calls.pop(call_key, None)
                elif action == "fallback-tcp":
                    if call is None:
                        continue
                    call["protocol"] = "tcp"
                    call["accepted"] = True

                await manager.send_personal_message(
                    {
                        "type": "voice-call",
                        "action": "incoming" if action == "invite" else action,
                        "sender": username,
                        "protocol": (call or {}).get("protocol", data.get("protocol", "tcp")),
                    },
                    target_ws,
                )

            elif event_type == "voice-audio":
                target = data.get("target")
                encoded_audio = data.get("audio")
                if (
                    not isinstance(target, str)
                    or not isinstance(encoded_audio, str)
                    or len(encoded_audio) > 22000
                ):
                    await manager.send_personal_message(
                        {"type": "voice-call-error", "error": "Invalid voice audio frame"},
                        websocket,
                    )
                    continue
                call = manager.voice_calls.get(manager.voice_call_key(username, target))
                try:
                    audio_bytes = base64.b64decode(encoded_audio, validate=True)
                except (binascii.Error, ValueError):
                    audio_bytes = b""
                if (
                    call is None
                    or not call["accepted"]
                    or len(audio_bytes) > 16384
                    or not audio_bytes
                    or len(audio_bytes) % 2
                ):
                    await manager.send_personal_message(
                        {"type": "voice-call-error", "error": "Invalid or unauthorized voice audio frame"},
                        websocket,
                    )
                    continue
                target_ws = manager.get_socket_by_username(target)
                if target_ws is not None:
                    await manager.send_personal_message(
                        {
                            "type": "voice-audio",
                            "sender": username,
                            "audio": encoded_audio,
                        },
                        target_ws,
                    )

            if event_type == "webrtc-signal":
                target: str = str(data.get("target", ""))
                signal = data.get("signal")
                description = signal.get("description") if isinstance(signal, dict) else None
                candidate = signal.get("candidate") if isinstance(signal, dict) else None
                valid_signal = (
                    isinstance(signal, dict)
                    and (
                        signal.get("bye") is True
                        or signal.get("hangup") is True
                        or (
                            isinstance(description, dict)
                            and description.get("type") in {"offer", "answer"}
                            and isinstance(description.get("sdp"), str)
                        )
                        or (
                            isinstance(candidate, dict)
                            and isinstance(candidate.get("candidate"), str)
                        )
                    )
                )
                if (
                    not target
                    or not valid_signal
                    or len(json.dumps(signal)) > 65536
                ):
                    await manager.send_personal_message(
                        {"type": "webrtc-error", "error": "Invalid WebRTC signaling message"},
                        websocket,
                    )
                    continue
                target_ws = manager.get_socket_by_username(target)
                if target_ws is None:
                    await manager.send_personal_message(
                        {"type": "webrtc-error", "error": f"{target} is not connected"},
                        websocket,
                    )
                    continue
                await manager.send_personal_message(
                    {"type": "webrtc-signal", "sender": username, "signal": signal},
                    target_ws,
                )

            elif event_type == "typing":
                target: str = str(data.get("target", "all"))
                typing_payload: Dict[str, Any] = {
                    "type": "typing",
                    "sender": username,
                    "target": target,
                }
                if target == "all":
                    for ws in manager.active_connections:
                        if ws != websocket:
                            await manager.send_personal_message(typing_payload, ws)
                else:
                    target_ws: Optional[WebSocket] = manager.get_socket_by_username(target)
                    if target_ws and target_ws != websocket:
                        await manager.send_personal_message(typing_payload, target_ws)

            elif event_type == "message":
                target_chat: str = str(data.get("target", "all"))
                content: str = str(data.get("content", ""))
                kind: str = str(data.get("kind", "text"))

                if kind == "text":
                    if target_chat == "all":
                        tcp_writer.write(encode_frame({"type": "msg", "text": content}))
                    else:
                        tcp_writer.write(
                            encode_frame({"type": "dm", "to": target_chat, "text": content})
                        )
                    await tcp_writer.drain()
                else:
                    msg_payload: Dict[str, Any] = {
                        "type": "message",
                        "sender": username,
                        "target": target_chat,
                        "kind": kind,
                        "content": content,
                    }
                    if "duration" in data:
                        msg_payload["duration"] = data["duration"]

                    if target_chat == "all":
                        await manager.broadcast(msg_payload)
                    else:
                        target_sock: Optional[WebSocket] = manager.get_socket_by_username(target_chat)
                        if target_sock:
                            await manager.send_personal_message(msg_payload, target_sock)
                        if target_sock != websocket:
                            await manager.send_personal_message(msg_payload, websocket)

            elif event_type in (
                "call-invite",
                "call-accept",
                "call-reject",
                "call-hangup",
                "call-mode",
                "webrtc-offer",
                "webrtc-answer",
                "webrtc-ice",
                "tcp-audio-chunk",
                "call-ping",
                "call-pong",
            ):
                target_peer: str = str(data.get("target", ""))
                target_sock = manager.get_socket_by_username(target_peer)
                if target_sock:
                    relay_payload: Dict[str, Any] = dict(data)
                    relay_payload["sender"] = username
                    await manager.send_personal_message(relay_payload, target_sock)
                elif event_type == "call-invite":
                    await manager.send_personal_message({
                        "type": "call-reject",
                        "sender": target_peer,
                        "target": username,
                        "reason": f"{target_peer} is offline.",
                    }, websocket)

    except (WebSocketDisconnect, RuntimeError, OSError):
        pass
    finally:
        relay_task.cancel()
        ping_task.cancel()
        await asyncio.gather(relay_task, ping_task, return_exceptions=True)

        left_user: str = manager.disconnect(websocket)
        for call_key in list(manager.voice_calls):
            if left_user not in call_key:
                continue
            manager.voice_calls.pop(call_key, None)
            remaining_user = call_key[1] if call_key[0] == left_user else call_key[0]
            remaining_socket = manager.get_socket_by_username(remaining_user)
            if remaining_socket is not None:
                await manager.send_personal_message(
                    {"type": "voice-call", "action": "hangup", "sender": left_user},
                    remaining_socket,
                )
        if not tcp_writer.is_closing():
            try:
                tcp_writer.write(encode_frame({"type": "bye"}))
                await tcp_writer.drain()
            except OSError:
                pass
            try:
                tcp_writer.close()
                await tcp_writer.wait_closed()
            except OSError:
                pass