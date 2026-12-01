# TCP Chat Application Protocol Specification (`PROTOCOL.md`)

## 1. Transport & Framing

- **Transport:** Raw TCP (`SOCK_STREAM`), default port `5000` (configurable via `TCP_PORT`).
- **Socket Options:** `TCP_NODELAY` enabled (disables Nagle's algorithm for low-latency interactive chat), TCP keep-alive (~30 s), idle timeout (~5 min).
- **Framing:** **Newline-Delimited JSON (NDJSON)**.
  - Every message is a single UTF-8 JSON object terminated by `\n` (LF).
  - The server also accepts `\r\n` (CRLF) so `nc` and `telnet` clients work interactively.
  - **Maximum frame size:** `16 KiB` (`16384` bytes). Any line exceeding this limit causes the server to send `error{code:"frame_too_large"}` and close the connection.
  - **Why framing is required:** TCP is a **byte stream**, not a message-oriented protocol. A single `recv()` call may return half a JSON object, multiple JSON objects concatenated together, or even a multi-byte UTF-8 emoji split across two reads. The server uses an incremental UTF-8 decoder + line buffer to reassemble complete frames deterministically.

---

## 2. Client → Server Messages

| `type` | Fields | Description |
|---|---|---|
| `hello` | `username: string` | Must be the **first** message after connecting. Registers the user (`^[A-Za-z0-9_-]{2,20}$`, unique ignoring case). |
| `msg` | `text: string` | Broadcast a group chat message (`1–1000` characters) to all connected users. |
| `dm` | `to: string, text: string` | Send a private direct message (`1–1000` characters) to `to`. |
| `list` | *(none)* | Request the current list of online usernames. |
| `ping` | `t: number` | Application-level ping; server replies with `pong{t}` for RTT measurement. |
| `bye` | *(none)* | Polite disconnect; server logs `client_bye` and closes the socket cleanly (FIN). |

---

## 3. Server → Client Messages

| `type` | Fields | Description |
|---|---|---|
| `welcome` | `username, client:{ip,port}, server:{ip,port}, users: string[], history: object[]` | Sent immediately after a valid `hello`. Confirms the 4-tuple connection endpoints and recent chat history. |
| `msg` | `seq: number, from: string, text: string, ts: string` | Group message broadcast. |
| `dm` | `seq: number, from: string, to: string, text: string, ts: string` | Direct message delivered to recipient and echoed to sender. |
| `joined` | `username: string, users: string[], ts: string` | Broadcast when a user completes `hello`. |
| `left` | `username: string, reason: string, users: string[], ts: string` | Broadcast when a user disconnects (`bye`, `peer_fin`, `connection_reset`, `idle_timeout`, `error_limit`, `server_shutdown`). |
| `users` | `users: string[]` | Response to `list`. |
| `pong` | `t: number` | Response to `ping`. |
| `error` | `code: string, message: string` | Validation or protocol error. |

---

## 4. Validation & Error Codes

| `code` | Meaning |
|---|---|
| `malformed` | Invalid UTF-8, invalid JSON, or JSON value is not an object. |
| `not_identified` | Client sent `msg`, `dm`, or `list` before completing `hello`. |
| `invalid_username` | Username does not match `^[A-Za-z0-9_-]{2,20}$`. |
| `username_taken` | Another connected client already uses that username (case-insensitive). |
| `invalid_text` | Message text is empty, whitespace-only, not a string, or > 1000 chars. |
| `recipient_offline` | `dm` target username is not currently connected. |
| `unknown_type` | Unrecognized `type` field. |
| `frame_too_large` | Line exceeded `16 KiB`; connection is closed. |

**Abuse protection:** If a single connection triggers **10 errors**, the server logs `error_limit_exceeded` and closes the connection.
