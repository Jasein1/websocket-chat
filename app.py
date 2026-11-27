from __future__ import annotations
import json
import os
from typing import Dict, List, Optional, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from starlette.requests import Request
from starlette.responses import Response
from udp_test_api import router as udp_test_router


app: FastAPI = FastAPI()
templates: Jinja2Templates = Jinja2Templates(directory="templates")
app.include_router(udp_test_router)


class ChatRoomManager:
    def __init__(self) -> None:
        self.active_connections: Dict[WebSocket, str] = {}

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


@app.get("/", response_class=HTMLResponse)
async def get(request: Request) -> Response:
    rtc_ice_servers = [{"urls": "stun:stun.l.google.com:19302"}]
    configured_ice_servers = os.environ.get("RTC_ICE_SERVERS", "").strip()
    if configured_ice_servers:
        parsed_ice_servers = json.loads(configured_ice_servers)
        if not isinstance(parsed_ice_servers, list) or not all(
            isinstance(server, dict) for server in parsed_ice_servers
        ):
            raise ValueError("RTC_ICE_SERVERS must be a JSON array of ICE server objects")
        rtc_ice_servers.extend(parsed_ice_servers)
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={"rtc_ice_servers": rtc_ice_servers},
    )


@app.websocket("/ws/{username}")
async def websocket_endpoint(websocket: WebSocket, username: str) -> None:
    await manager.connect(websocket, username)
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

    except WebSocketDisconnect:
        left_user: str = manager.disconnect(websocket)
        await manager.broadcast({
            "type": "system",
            "target": "all",
            "sender": "System",
            "text": f"{left_user} left the server.",
            "event": "leave"
        })
        await manager.broadcast_user_list()