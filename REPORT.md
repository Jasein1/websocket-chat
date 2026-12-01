# Design, Implementation and Cloud Deployment of a Multi-User TCP Chat Application

**Course:** CSC 423 — Data Communication and Networking (400 Level)  
**Author:** Jason (`Jasein1`)  
**Repository:** https://github.com/Jasein1/websocket-chat  

---

## 1. Introduction & Objectives

This project designs, implements, tests, benchmarks, and deploys a multi-user TCP chat application with real-time group messaging, direct messaging (DMs), voice notes, and switchable UDP/TCP voice calling.

**Core objectives:**
1. Implement a raw TCP chat server (`asyncio.start_server`) with explicit NDJSON message framing, input validation, `TCP_NODELAY`, TCP keep-alive, idle timeout, and clean handling of both normal close (**FIN**) and abrupt termination (**RST**).
2. Provide both a CLI TCP client (`tcp_chat/client.py`) and a browser UI (`templates/index.html`) bridged to the raw TCP server via a WebSocket gateway (`app.py`) for cloud deployment on Render.
3. Evaluate transport-layer trade-offs via a separate UDP vs. TCP comparison benchmark (`udp_tcp_bench.py`) and a local UDP voice call bridge (`udp_call.py`), supported by Wireshark `.pcapng` packet captures.

---

## 2. Requirements Checklist

| # | Requirement | Implementation |
|---|---|---|
| 1 | Multi-user raw TCP chat server | `tcp_chat/server.py` (`TCPChatServer`, default `TCP_PORT=5000`) |
| 2 | TCP client + Browser WebSocket UI | `tcp_chat/client.py` + `templates/index.html` via `app.py` gateway |
| 3 | Validated unique usernames, group & DM | `validate_username()` (`^[A-Za-z0-9_-]{2,20}$`), case-insensitive uniqueness, `msg` & `dm` |
| 4 | Connect, FIN & RST handling + cleanup | `peer_fin_received`, `connection_reset`, single `_cleanup_session()`, `SIGINT`/`SIGTERM` |
| 5 | Documented protocol & NDJSON framing | `PROTOCOL.md` + `NDJSONDecoder` (incremental UTF-8, split/combined reads, `16 KiB` cap) |
| 6 | Input validation & error logging | `error{code,message}`, `10`-error disconnect limit, structured server logs |
| 7 | Automated tests (≥3 clients, reconnect) | `tests/test_tcp_chat.py` (8 unit + integration tests) |
| 8 | Four Wireshark experiments | Documented in §6 with `.pcapng` filters & procedures |
| 9 | Separate UDP vs TCP comparison tool | `udp_tcp_bench.py` (`--proto udp\|tcp`, `--pause N`, JSON/CSV + `summarize`) |
| 10 | Cloud deployment on Render | `app.py` (`0.0.0.0:$PORT`, `/health`, 25s WS ping → `127.0.0.1:5000`), `Dockerfile` |
| 11 | Report & Viva defense | This document (`REPORT.md`) |

---

## 3. System Architecture

### 3.1 Cloud Deployment Architecture (Render WebSocket Gateway)

Render Web Services expose a single public HTTPS/WSS port (**443** routed to `$PORT`) and do not expose raw TCP port 5000 or UDP to the internet. To preserve a genuine raw TCP chat server for every user, `app.py` runs **both** the FastAPI WebSocket gateway (on `0.0.0.0:$PORT`) and `TCPChatServer` (on `127.0.0.1:5000`) inside one process:

```mermaid
flowchart LR
    B["Browser / WebSocket Client"] -- "WSS (TLS over TCP 443)" --> R["Render Edge Proxy (TLS Termination)"]
    R -- "WS over TCP ($PORT)" --> G["FastAPI WebSocket Gateway (app.py)"]
    G -- "1 TCP Socket per User (NDJSON over 127.0.0.1:5000)" --> S["Raw TCP Chat Server (tcp_chat/server.py)"]
    CLI["CLI TCP Client (tcp_chat/client.py)"] -- "Local Raw TCP:5000" --> S
```

### 3.2 Voice & UDP Subsystems

- **Voice Notes:** Recorded in-browser after explicit microphone permission (`#micPermissionModal`), sent as base64 audio payloads over WebSocket.
- **Live Voice Calls (`app.py` + `templates/index.html`):** Signalled over TCP; media uses **WebRTC (SRTP over UDP)** with STUN (`stun:stun.l.google.com:19302`) and optional TURN (`TURN_URLS`, `TURN_USERNAME`, `TURN_CREDENTIAL`), plus live switching/fallback to **TCP WebSocket PCM relay**.
- **Guaranteed-Visible Local UDP Voice (`udp_call.py`):** Captures 16 kHz / 20 ms PCM frames (`640 B`) and transmits one UDP datagram per frame with an 18-byte `VC` header (`magic | seq | timestamp | sentAt`) for direct Wireshark inspection.

---

## 4. Implementation & Protocol (`PROTOCOL.md`)

- **Framing:** Newline-delimited JSON (`\n`, also accepting `\r\n` for `nc`/`telnet`).
- **Incremental UTF-8 Decoder:** `codecs.getincrementaldecoder("utf-8")` prevents multi-byte characters (such as emojis) split across TCP `recv()` calls from raising `UnicodeDecodeError`.
- **Socket Options (`configure_tcp_socket`):**
  - `TCP_NODELAY = 1`: disables Nagle's algorithm so interactive chat frames are sent immediately without waiting for small-packet coalescing.
  - `SO_KEEPALIVE = 1` (~30 s idle, 10 s interval): detects silent half-open connections when a peer loses power or network without sending FIN/RST.

See [PROTOCOL.md](PROTOCOL.md) for the complete message and error code specification.

---

## 5. TCP vs. UDP Analysis (Assignment Questions)

1. **Why TCP for chat?**  
   Chat requires **guaranteed, in-order delivery** of every message, username handshake, and presence event (`joined`/`left`). Missing or reordered JSON lines would corrupt conversation history and application state.
2. **What guarantees does TCP provide?**  
   Connection setup (3-way handshake), byte-level sequence numbers and ACKs, automatic retransmission on loss (Fast Retransmit / RTO), in-order delivery to the application, flow control (advertised receive window), congestion control, and orderly teardown (FIN).
3. **TCP vs. UDP:**  
   TCP is connection-oriented, reliable, ordered, and stream-based (20+ byte header). UDP is connectionless, best-effort, unordered, and message-boundary-preserving (8-byte header, no handshake, no ACKs, no retransmissions).
4. **Which parts of chat could use UDP?**  
   **Real-time voice/video**, **typing indicators**, and **ephemeral presence heartbeats**—data that becomes useless if delayed by retransmission.
5. **What happens when UDP packets are lost or reordered?**  
   They are **never retransmitted or reordered** by the transport layer. Our `udp_tcp_bench.py` and `udp_call.py` explicitly count missing sequence numbers, duplicates, and out-of-order arrivals; in voice calls this manifests as brief audio glitches rather than multi-second stalls.
6. **How do sockets and ports enable process-to-process communication?**  
   IP addresses route packets **host-to-host**; 16-bit port numbers identify **processes** on a host. A listening socket on `(0.0.0.0, 5000)` accepts connections and creates a separate connected socket per client, uniquely demultiplexed by the **4-tuple** `(client IP, client ephemeral port, server IP, 5000)`.
7. **What happens when a client disconnects?**  
   - **Normal close (FIN):** `reader.read()` returns `b""`; server logs `peer_fin_received` and runs `_cleanup_session()`, removing the user and broadcasting `left{reason:"peer_fin"}` (or `"bye"`).
   - **Abrupt close (RST):** e.g., `/crash` using `SO_LINGER(1, 0)`; `reader.read()` raises `ConnectionResetError`, server logs `connection_reset`, and `_cleanup_session()` frees resources and broadcasts `left{reason:"connection_reset"}`.
8. **Extra — Why does TCP need application framing?**  
   TCP is an unstructured **byte stream**; it does not preserve `write()` boundaries. One `read()` may contain half a JSON line, multiple lines concatenated, or a split UTF-8 emoji.
9. **Extra — What can TCP NOT guarantee after a failure?**  
   A TCP ACK only confirms that the **peer OS kernel** received the bytes into its receive buffer—not that the application parsed or processed them. After a crash, the sender cannot know which in-flight messages were handled, and a new connection starts a fresh byte stream with no automatic replay.
10. **Extra — How captures support these conclusions:**  
    Wireshark shows exact byte lengths (e.g., `hello` = JSON + 1 byte `\n`), retransmissions keeping TCP at 100/100 delivery under 10% loss at the cost of higher max RTT, and UDP dropping ~10% of datagrams with zero retransmissions.

---

## 6. Automated Testing & Benchmark Verification

Run the automated test suite:
```powershell
python -m unittest discover -s tests -v
```
Tests covered (`tests/test_tcp_chat.py`):
- 1-byte-at-a-time split reads with multi-byte UTF-8 emojis (`🚀🔥`)
- Combined & 1.5-frame reads, `\r\n` support, malformed JSON rejection, `>16 KiB` oversize rejection
- Username & text validation helpers
- Integration: 3 simultaneous clients (`Alice`, `Bob`, `Carol`), split-write group chat, private DM, polite `bye` (FIN) + reconnect while others stay connected, malformed JSON resilience, and abrupt RST (`SO_LINGER(1, 0)`).

Run the UDP vs. TCP comparison tool:
```powershell
# Terminal 1 & 2 (receivers)
python udp_tcp_bench.py receiver --proto udp --port 6001 --label baseline
python udp_tcp_bench.py receiver --proto tcp --port 6002 --label baseline

# Terminal 3 (senders; add --pause 5 when testing with clumsy 10% loss)
python udp_tcp_bench.py sender --proto udp --port 6001 --count 100 --interval 20 --label baseline
python udp_tcp_bench.py sender --proto tcp --port 6002 --count 100 --interval 20 --label baseline
python udp_tcp_bench.py summarize --dir bench_results
```

---

## 7. Wireshark Experiments Guide (Windows + Npcap Loopback)

1. **Experiment 1 — Handshake & Framing:**  
   Filter: `tcp.port == 5000` (capture on *Adapter for loopback traffic capture*). Disable *Relative sequence numbers* in TCP preferences to show real ISNs (`ACK = ISN + 1`), MSS, Window Scale, SACK, and `hello` length (`JSON + 1` for `\n`).
2. **Experiment 2 — Loss & Retransmission (10% drop via `clumsy`):**  
   `clumsy` filter: `outbound and ip.DstAddr >= 127.0.0.1 and ip.DstAddr <= 127.255.255.255 and (tcp.DstPort == 5000 or tcp.SrcPort == 5000)`. Start during `--pause 5` countdown.  
   Wireshark filter: `tcp.analysis.retransmission || tcp.analysis.duplicate_ack`.
3. **Experiment 3 — FIN vs. RST:**  
   Connect two CLI clients (`--name Alice` and `--name Bob`), run `/quit` on Alice and `/crash` on Bob.  
   Wireshark filter: `tcp.flags.fin == 1 || tcp.flags.reset == 1`.
4. **Experiment 4 — Flow Control & Performance:**  
   Filter: `tcp.port == 5000`. Inspect calculated receive window (`Window × Window Scale`) during a 100-message burst.
5. **UDP vs. TCP & UDP Voice:**  
   Comparison filter: `udp.port == 6001 || tcp.port == 6002` (untick X11 on port 6002 under *Analyze → Enabled Protocols*).  
   UDP Voice (`udp_call.py`): `udp.port == 7001 || udp.port == 7002`.
6. **Live Render Site (Wi-Fi):**  
   Filter: `tls.handshake.extensions_server_name contains "onrender"` → *Conversation Filter → TCP* (shows TLS over TCP port **443**, ~200 ms WAN RTT, encrypted Application Data).

---

## 8. Cloud Deployment on Render

- **Service Type:** Web Service (Docker or Python 3)
- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `uvicorn app:app --host 0.0.0.0 --port $PORT` (also set in `Dockerfile`)
- **Health Check Path:** `/health` (returns `{"status": "ok", "tcp_port": 5000}`)
- **Environment Variables:** None required for basic chat (optional `TCP_PORT`, `TURN_URLS`, `TURN_USERNAME`, `TURN_CREDENTIAL`; never commit secrets to Git).
- **TLS & Ports:** Render terminates TLS at its edge on port **443** and forwards traffic to `0.0.0.0:$PORT`. The browser automatically uses `wss://` on HTTPS.
- **Cost Statement:** **$0/month** on Render's Free Tier (sleeps after ~15 minutes of inactivity; ~50 s cold start on first request).

---

## 9. References

- RFC 9293 — *Transmission Control Protocol (TCP)*
- RFC 768 — *User Datagram Protocol (UDP)*
- RFC 6455 — *The WebSocket Protocol*
- Kurose, J. F., & Ross, K. W. — *Computer Networking: A Top-Down Approach* (Chapter 3: Transport Layer)
