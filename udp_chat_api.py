"""HTTPS control-plane routes for UDP chat clients and their local agents."""

import json
import os
import secrets
import threading
import time
from collections import defaultdict, deque
from typing import Dict, Literal, Optional

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

from udp_chat import UDP_PORT, _peer_lock, udp_peers

UDP_CHAT_AGENT_TOKEN = os.environ.get(
    "UDP_CHAT_AGENT_TOKEN",
    os.environ.get("UDP_CHAT_TOKEN", os.environ.get("UDP_TEST_AGENT_TOKEN", "")),
)
MAX_CHAT_BYTES = 900
MAX_UDP_DATAGRAM_SIZE = 1200
MAX_PENDING_MESSAGES = 500
PEER_TIMEOUT_SECONDS = 60

router = APIRouter()
_lock = threading.Lock()
_agent_commands: Dict[str, deque] = defaultdict(deque)
_browser_events: Dict[str, deque] = defaultdict(deque)


class ChatSendRequest(BaseModel):
    username: str = Field(min_length=1, max_length=32)
    target: str = Field(default="all", max_length=32)
    content: str = Field(min_length=1, max_length=900)


class AgentIncomingMessage(BaseModel):
    username: str = Field(min_length=1, max_length=32)
    message: dict


def _authorize_agent(token: Optional[str]) -> None:
    if not UDP_CHAT_AGENT_TOKEN:
        raise HTTPException(status_code=503, detail="UDP chat agent is not configured")
    if token is None or not secrets.compare_digest(token, UDP_CHAT_AGENT_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid UDP chat agent token")


def enqueue_udp_chat_event(username: str, message: dict) -> None:
    with _lock:
        events = _browser_events[username]
        events.append(message)
        while len(events) > MAX_PENDING_MESSAGES:
            events.popleft()


@router.get("/api/udp-chat/status")
async def udp_chat_status(username: str):
    now = time.time()
    with _peer_lock:
        online = any(
            peer["username"] == username
            and now - peer["last_seen"] < PEER_TIMEOUT_SECONDS
            for peer in udp_peers.values()
        )
    return {
        "online": online,
        "host": os.environ.get("UDP_TEST_TARGET_HOST", ""),
        "port": UDP_PORT,
    }

@router.post("/api/udp-chat/send")
async def queue_udp_chat_message(message: ChatSendRequest):
    if len(message.content.encode("utf-8")) > MAX_CHAT_BYTES:
        raise HTTPException(status_code=413, detail="UDP chat messages are limited to 900 UTF-8 bytes")
    client_payload = {
        "type": "chat",
        "target": message.target,
        "content": message.content,
    }
    encoded_size = len(
        json.dumps(
            client_payload,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
    )
    if encoded_size + 128 > MAX_UDP_DATAGRAM_SIZE:
        raise HTTPException(
            status_code=413,
            detail="This message is too large to fit in one UDP chat datagram",
        )
    with _lock:
        commands = _agent_commands[message.username]
        if len(commands) >= MAX_PENDING_MESSAGES:
            raise HTTPException(status_code=429, detail="UDP agent queue is full")
        commands.append(
            {
                "type": "chat",
                "target": message.target,
                "content": message.content,
            }
        )
    return {"queued": True}


@router.post("/api/udp-chat/agent/command")
async def queue_udp_agent_command(
    username: str,
    action: Literal["auth", "quit"],
):
    if action not in {"auth", "quit"}:
        raise HTTPException(status_code=422, detail="Unsupported agent command")
    with _lock:
        commands = _agent_commands[username]
        if len(commands) >= MAX_PENDING_MESSAGES:
            raise HTTPException(status_code=429, detail="UDP agent queue is full")
        commands.append({"type": action})
    return {"queued": True}


@router.get("/api/udp-chat/agent/pending")
async def get_udp_agent_commands(
    username: str,
    x_udp_test_agent_token: Optional[str] = Header(default=None),
):
    _authorize_agent(x_udp_test_agent_token)
    with _lock:
        commands = _agent_commands[username]
        pending = list(commands)
        commands.clear()
    return {"commands": pending}


@router.post("/api/udp-chat/agent/incoming")
async def receive_udp_agent_message(
    incoming: AgentIncomingMessage,
    x_udp_test_agent_token: Optional[str] = Header(default=None),
):
    _authorize_agent(x_udp_test_agent_token)
    message = incoming.message
    if message.get("type") != "chat":
        raise HTTPException(status_code=422, detail="Only UDP chat events are accepted")
    sender = message.get("sender")
    content = message.get("content")
    if (
        not isinstance(sender, str)
        or not isinstance(content, str)
        or len(content.encode("utf-8")) > MAX_CHAT_BYTES
    ):
        raise HTTPException(status_code=422, detail="Invalid incoming chat event")
    enqueue_udp_chat_event(incoming.username, message)
    return {"queued": True}


@router.get("/api/udp-chat/messages")
async def get_udp_chat_messages(username: str):
    with _lock:
        events = _browser_events[username]
        messages = list(events)
        events.clear()
    return {"messages": messages}
