"""Guaranteed-visible local UDP voice demo (§4.3).

Usage:
  Terminal 1 (User A): python udp_call.py --name A --port 7001 --peer 127.0.0.1:7002 --web 8081
  Terminal 2 (User B): python udp_call.py --name B --port 7002 --peer 127.0.0.1:7001 --web 8082
Then open http://localhost:8081 and http://localhost:8082 in Chrome/Edge.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
from contextlib import asynccontextmanager
import json
import struct
import time
from typing import Optional, Tuple

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

# Header: magic(2s="VC"), seq(uint32), timestamp(uint32), sentAt(double ms)
HEADER_FMT = "!2sIId"
HEADER_SIZE = struct.calcsize(HEADER_FMT)  # 18 bytes
SAMPLE_RATE = 16000
FRAME_SAMPLES = 320  # 20 ms at 16 kHz


class UDPVoiceBridge(asyncio.DatagramProtocol):
    def __init__(self, peer_addr: Tuple[str, int]) -> None:
        self.peer_addr = peer_addr
        self.transport: Optional[asyncio.DatagramTransport] = None
        self.ws: Optional[WebSocket] = None
        self.loop = asyncio.get_event_loop()

        self.tx_seq = 0
        self.tx_ts = 0

        self.rx_count = 0
        self.rx_expected_seq: Optional[int] = None
        self.rx_max_seq = 0
        self.rx_lost = 0
        self.rx_dup = 0
        self.rx_ooo = 0
        self.rx_seen: set[int] = set()
        self.jitter_ms = 0.0
        self._last_transit_ms: Optional[float] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def send_pcm(self, pcm_bytes: bytes) -> None:
        if self.transport is None:
            return
        self.tx_seq += 1
        self.tx_ts += FRAME_SAMPLES
        header = struct.pack(
            HEADER_FMT,
            b"VC",
            self.tx_seq,
            self.tx_ts,
            time.perf_counter() * 1000.0,
        )
        self.transport.sendto(header + pcm_bytes, self.peer_addr)

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        if len(data) <= HEADER_SIZE:
            return
        magic, seq, ts, sent_at = struct.unpack(HEADER_FMT, data[:HEADER_SIZE])
        if magic != b"VC":
            return
        pcm = data[HEADER_SIZE:]

        now_ms = time.perf_counter() * 1000.0
        self.rx_count += 1
        if seq in self.rx_seen:
            self.rx_dup += 1
        else:
            self.rx_seen.add(seq)
            if self.rx_expected_seq is None:
                self.rx_expected_seq = seq + 1
                self.rx_max_seq = seq
            else:
                if seq < self.rx_max_seq:
                    self.rx_ooo += 1
                elif seq > self.rx_expected_seq:
                    self.rx_lost += seq - self.rx_expected_seq
                if seq > self.rx_max_seq:
                    self.rx_max_seq = seq
                    self.rx_expected_seq = seq + 1

        # RFC 3550 interarrival jitter estimate (in ms)
        transit = now_ms - sent_at
        if self._last_transit_ms is not None:
            d = abs(transit - self._last_transit_ms)
            self.jitter_ms += (d - self.jitter_ms) / 16.0
        self._last_transit_ms = transit

        if self.ws is not None:
            payload = {
                "type": "audio",
                "seq": seq,
                "ts": ts,
                "pcm": base64.b64encode(pcm).decode("ascii"),
                "stats": {
                    "tx": self.tx_seq,
                    "rx": self.rx_count,
                    "lost": self.rx_lost,
                    "dup": self.rx_dup,
                    "ooo": self.rx_ooo,
                    "jitter_ms": round(self.jitter_ms, 2),
                },
            }
            asyncio.create_task(self._push_ws(payload))

    async def _push_ws(self, payload: dict) -> None:
        if self.ws is None:
            return
        try:
            await self.ws.send_text(json.dumps(payload))
        except Exception:
            self.ws = None


def build_app(name: str, listen_port: int, peer_host: str, peer_port: int) -> FastAPI:
    bridge_holder: dict[str, UDPVoiceBridge] = {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: UDPVoiceBridge((peer_host, peer_port)),
            local_addr=("0.0.0.0", listen_port),
        )
        bridge_holder["bridge"] = protocol
        print(f"[UDP Voice:{name}] UDP=0.0.0.0:{listen_port} -> Peer={peer_host}:{peer_port}")
        try:
            yield
        finally:
            transport.close()

    app = FastAPI(lifespan=lifespan)

    html_page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>UDP Voice Demo — {name}</title>
  <style>
    body {{ font-family: system-ui, sans-serif; background: #1e1f22; color: #dbdee1; padding: 2rem; max-width: 640px; margin: auto; }}
    .card {{ background: #2b2d31; padding: 1.5rem; border-radius: 10px; border: 1px solid rgba(255,255,255,0.08); }}
    button {{ padding: 0.7rem 1.2rem; border: none; border-radius: 6px; font-weight: 600; cursor: pointer; margin-right: 0.5rem; }}
    .start {{ background: #23a55a; color: #fff; }}
    .stop {{ background: #f23f43; color: #fff; }}
    .stats {{ margin-top: 1rem; font-family: monospace; background: #111214; padding: 1rem; border-radius: 8px; line-height: 1.6; }}
  </style>
</head>
<body>
  <div class="card">
    <h2>UDP Voice Call Demo — Node {name}</h2>
    <p>Local UDP Port: <strong>{listen_port}</strong> &rarr; Peer: <strong>{peer_host}:{peer_port}</strong></p>
    <p style="font-size:0.9rem;color:#949ba4;">16 kHz / 20 ms frames (320 samples = 640 B PCM + 18 B <code>VC</code> header per UDP datagram)</p>
    <button class="start" onclick="startVoice()">Ask Mic Permission & Start Call</button>
    <button class="stop" onclick="stopVoice()">Stop</button>
    <div id="stats" class="stats">Status: Idle</div>
  </div>
  <script>
    let ws = null, audioCtx = null, micStream = null, proc = null, nextPlayTime = 0;
    const statsEl = document.getElementById("stats");

    function connectWS() {{
      const proto = location.protocol === "https:" ? "wss://" : "ws://";
      ws = new WebSocket(proto + location.host + "/ws");
      ws.onmessage = (ev) => {{
        const msg = JSON.parse(ev.data);
        if (msg.type === "audio") {{
          playPCM(msg.pcm);
          const s = msg.stats;
          statsEl.innerHTML =
            `TX Packets: ${{s.tx}} | RX Packets: ${{s.rx}}<br>` +
            `Lost: ${{s.lost}} | Out-of-Order: ${{s.ooo}} | Duplicates: ${{s.dup}}<br>` +
            `RFC 3550 Jitter: ${{s.jitter_ms}} ms`;
        }}
      }};
    }}

    function playPCM(b64) {{
      if (!audioCtx) return;
      const bin = atob(b64);
      const buf = new ArrayBuffer(bin.length);
      const view = new Uint8Array(buf);
      for (let i = 0; i < bin.length; i++) view[i] = bin.charCodeAt(i);
      const int16 = new Int16Array(buf);
      const audioBuf = audioCtx.createBuffer(1, int16.length, 16000);
      const ch = audioBuf.getChannelData(0);
      for (let i = 0; i < int16.length; i++) ch[i] = int16[i] / 32768;
      const src = audioCtx.createBufferSource();
      src.buffer = audioBuf;
      src.connect(audioCtx.destination);
      const now = audioCtx.currentTime;
      if (nextPlayTime < now) nextPlayTime = now + 0.04;
      src.start(nextPlayTime);
      nextPlayTime += audioBuf.duration;
    }}

    async function startVoice() {{
      if (!confirm("Allow microphone access for UDP voice call?")) return;
      connectWS();
      audioCtx = new (window.AudioContext || window.webkitAudioContext)({{ sampleRate: 16000 }});
      micStream = await navigator.mediaDevices.getUserMedia({{ audio: true }});
      const source = audioCtx.createMediaStreamSource(micStream);
      proc = audioCtx.createScriptProcessor(1024, 1, 1);
      let carry = new Int16Array(0);
      proc.onaudioprocess = (e) => {{
        if (!ws || ws.readyState !== 1) return;
        const f32 = e.inputBuffer.getChannelData(0);
        const i16 = new Int16Array(f32.length);
        for (let i = 0; i < f32.length; i++) {{
          const s = Math.max(-1, Math.min(1, f32[i]));
          i16[i] = s < 0 ? s * 0x8000 : s * 0x7FFF;
        }}
        const combined = new Int16Array(carry.length + i16.length);
        combined.set(carry, 0);
        combined.set(i16, carry.length);
        let offset = 0;
        while (offset + 320 <= combined.length) {{
          const frame = combined.slice(offset, offset + 320);
          const bytes = new Uint8Array(frame.buffer);
          let bin = "";
          for (let j = 0; j < bytes.length; j++) bin += String.fromCharCode(bytes[j]);
          ws.send(JSON.stringify({{ type: "pcm", pcm: btoa(bin) }}));
          offset += 320;
        }}
        carry = combined.slice(offset);
      }};
      source.connect(proc);
      proc.connect(audioCtx.destination);
      statsEl.textContent = "Streaming 16 kHz / 20 ms UDP datagrams...";
    }}

    function stopVoice() {{
      if (proc) proc.disconnect();
      if (micStream) micStream.getTracks().forEach(t => t.stop());
      if (ws) ws.close();
      statsEl.textContent = "Status: Stopped";
    }}
  </script>
</body>
</html>"""

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return html_page

    @app.websocket("/ws")
    async def ws_endpoint(websocket: WebSocket) -> None:
        await websocket.accept()
        bridge = bridge_holder["bridge"]
        bridge.ws = websocket
        try:
            while True:
                raw = await websocket.receive_text()
                msg = json.loads(raw)
                if msg.get("type") == "pcm":
                    bridge.send_pcm(base64.b64decode(msg["pcm"]))
        except WebSocketDisconnect:
            if bridge.ws is websocket:
                bridge.ws = None

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Local UDP Voice Demo (§4.3)")
    parser.add_argument("--name", required=True)
    parser.add_argument("--port", type=int, required=True, help="Local UDP port")
    parser.add_argument("--peer", required=True, help="Peer host:port (e.g. 127.0.0.1:7002)")
    parser.add_argument("--web", type=int, required=True, help="Local HTTP/WS port")
    args = parser.parse_args()

    peer_host, peer_port_str = args.peer.rsplit(":", 1)
    app = build_app(args.name, args.port, peer_host, int(peer_port_str))
    uvicorn.run(app, host="127.0.0.1", port=args.web, log_level="warning")


if __name__ == "__main__":
    main()
