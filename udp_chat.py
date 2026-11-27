"""Isolated UDP chat listener and peer registry."""

import json
import hashlib
import hmac
import os
import secrets
import socket
import threading
import time
from typing import Dict, Optional, Tuple

UDP_PORT = int(os.environ.get("UDP_PORT", "9992"))
UDP_CHAT_TOKEN = os.environ.get(
    "UDP_CHAT_TOKEN",
    os.environ.get("UDP_CHAT_AGENT_TOKEN", os.environ.get("UDP_TEST_AGENT_TOKEN", "")),
)
UDP_BENCH_DROP_FIRST = int(os.environ.get("UDP_BENCH_DROP_FIRST", "0"))
MAX_DATAGRAM_SIZE = 1200
PEER_TIMEOUT_SECONDS = 60

Address = Tuple[str, int]
udp_peers: Dict[Address, dict] = {}
_peer_lock = threading.Lock()
_drop_tracker = set()
_drop_lock = threading.Lock()
_auth_challenges = {}
_listener: Optional[socket.socket] = None
_listener_thread: Optional[threading.Thread] = None
_stop_event = threading.Event()


def _encode(payload):
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _send(sock, payload, address):
    try:
        sock.sendto(_encode(payload), address)
    except OSError as error:
        print(f"UDP send to {address[0]}:{address[1]} failed: {error}", flush=True)


def _chat_message(username, message, sock, source):
    content = message.get("content")
    target = message.get("target", "all")
    if not isinstance(content, str) or not content or len(content.encode("utf-8")) > 900:
        _send(sock, {"type": "error", "error": "chat content must be 1-900 UTF-8 bytes"}, source)
        return
    if not isinstance(target, str) or len(target) > 32:
        _send(sock, {"type": "error", "error": "invalid chat target"}, source)
        return
    with _peer_lock:
        peers = list(udp_peers.items())

    packet = {
        "type": "chat",
        "sender": username,
        "target": target,
        "content": content,
        "ts": time.time(),
    }
    if len(_encode(packet)) > MAX_DATAGRAM_SIZE:
        _send(sock, {"type": "error", "error": "encoded UDP chat datagram exceeds 1200 bytes"}, source)
        return
    if target == "all":
        recipients = peers
    else:
        recipients = [
            (address, peer)
            for address, peer in peers
            if peer["username"] == target or address == source
        ]
    for address, _ in recipients:
        _send(sock, packet, address)

def _handle_datagram(sock, data, address):
    try:
        message = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        _send(sock, {"type": "error", "error": "invalid JSON/UTF-8 datagram"}, address)
        return
    if not isinstance(message, dict):
        _send(sock, {"type": "error", "error": "datagram must contain a JSON object"}, address)
        return

    message_type = message.get("type")
    if message_type == "auth":
        username = message.get("username")
        if (
            not isinstance(username, str)
            or not username.strip()
            or len(username) > 32
            or not UDP_CHAT_TOKEN
        ):
            _send(sock, {"type": "auth_error", "error": "invalid UDP peer credentials"}, address)
            return
        proof = message.get("proof")
        if proof is None:
            now = time.time()
            for pending_address, pending in list(_auth_challenges.items()):
                if now - pending[2] > 30:
                    _auth_challenges.pop(pending_address, None)
            if len(_auth_challenges) >= 10_000:
                _auth_challenges.pop(next(iter(_auth_challenges)))
            challenge = secrets.token_urlsafe(24)
            _auth_challenges[address] = (username, challenge, now)
            _send(
                sock,
                {"type": "auth_challenge", "username": username, "challenge": challenge},
                address,
            )
            return

        pending = _auth_challenges.pop(address, None)
        if pending is None:
            _send(sock, {"type": "auth_error", "error": "no pending UDP auth challenge"}, address)
            return
        pending_username, challenge, created_at = pending
        expected_proof = hmac.new(
            UDP_CHAT_TOKEN.encode("utf-8"),
            f"{pending_username}:{challenge}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        if (
            username != pending_username
            or time.time() - created_at > 30
            or not isinstance(proof, str)
            or not hmac.compare_digest(proof, expected_proof)
        ):
            _send(sock, {"type": "auth_error", "error": "invalid UDP auth proof"}, address)
            return
        with _peer_lock:
            udp_peers[address] = {"username": username, "last_seen": time.time()}
        _send(sock, {"type": "auth_ack", "username": username}, address)
        print(f"UDP peer authenticated: {username} at {address[0]}:{address[1]}", flush=True)
        return

    if message_type == "bench":
        sequence = message.get("seq")
        run_id = message.get("run_id")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 1:
            _send(sock, {"type": "error", "error": "bench seq must be a positive integer"}, address)
            return
        drop_first = message.get("drop_first", UDP_BENCH_DROP_FIRST)
        if not isinstance(drop_first, int) or isinstance(drop_first, bool):
            drop_first = UDP_BENCH_DROP_FIRST
        drop_key = (address, run_id, sequence)
        with _drop_lock:
            should_drop = sequence <= max(0, drop_first) and drop_key not in _drop_tracker
            if should_drop:
                _drop_tracker.add(drop_key)
            if len(_drop_tracker) > 10_000:
                _drop_tracker.clear()
        if should_drop:
            print(f"UDP bench simulated first-arrival drop seq={sequence} from {address}", flush=True)
            return
        ack = {"type": "bench_ack", "seq": sequence, "run_id": run_id}
        attempt = message.get("attempt")
        if isinstance(attempt, int) and not isinstance(attempt, bool):
            ack["attempt"] = attempt
        _send(sock, ack, address)
        return

    with _peer_lock:
        peer = udp_peers.get(address)
        if peer is not None:
            peer["last_seen"] = time.time()

    if message_type == "quit":
        with _peer_lock:
            peer = udp_peers.pop(address, None)
        if peer:
            print(f"UDP peer left: {peer['username']} at {address}", flush=True)
        return

    if message_type == "chat":
        if peer is None:
            _send(sock, {"type": "error", "error": "authenticate before sending chat"}, address)
            return
        _chat_message(peer["username"], message, sock, address)
        return

    _send(sock, {"type": "error", "error": "unsupported UDP message type"}, address)


def _expire_peers():
    cutoff = time.time() - PEER_TIMEOUT_SECONDS
    with _peer_lock:
        expired = [
            address
            for address, peer in udp_peers.items()
            if peer["last_seen"] < cutoff
        ]
        for address in expired:
            udp_peers.pop(address, None)


def _listen():
    while not _stop_event.is_set():
        try:
            data, address = _listener.recvfrom(MAX_DATAGRAM_SIZE)
        except socket.timeout:
            _expire_peers()
            continue
        except OSError as error:
            if not _stop_event.is_set():
                print(f"UDP listener receive failed: {error}", flush=True)
            break
        try:
            _handle_datagram(_listener, data, address)
        except Exception as error:
            print(f"UDP datagram processing failed from {address}: {error}", flush=True)


def start_udp_listener():
    global _listener, _listener_thread
    if _listener_thread and _listener_thread.is_alive():
        return
    _stop_event.clear()
    _listener = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    _listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    _listener.bind(("0.0.0.0", UDP_PORT))
    _listener.settimeout(0.5)
    _listener_thread = threading.Thread(target=_listen, name="udp-chat-listener", daemon=True)
    _listener_thread.start()
    print(f"UDP chat listener started on 0.0.0.0:{UDP_PORT}", flush=True)


def stop_udp_listener():
    global _listener
    _stop_event.set()
    if _listener is not None:
        _listener.close()
        _listener = None
    if _listener_thread is not None:
        _listener_thread.join(timeout=2)
