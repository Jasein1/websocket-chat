"""Standalone cleartext UDP benchmark sender, receiver, and optional web agent."""

import argparse
import hashlib
import hmac
import json
import os
import socket
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

UDP_PORT = int(os.environ.get("UDP_PORT", "9992"))
DEFAULT_COUNT = 100
MAX_COUNT = 1000
MAX_RETRIES = 10
MAX_INTERVAL_MS = 60_000
DEFAULT_ACK_TIMEOUT = 1.0
MAX_DATAGRAM_SIZE = 1200
AGENT_POLL_SECONDS = 1.0


def json_bytes(payload):
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def parse_datagram(data):
    payload = json.loads(data.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("JSON datagram must be an object")
    return payload


def receiver(args):
    datagrams_received = 0
    accepted_sequences = []
    accepted_sequence_set = set()
    duplicates = 0
    dropped_sequences = set()
    unique_arrivals = set()

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind(("0.0.0.0", args.port))
        print(
            f"UDP receiver listening on 0.0.0.0:{args.port}; "
            f"Wireshark filter: udp.port == {args.port}",
            flush=True,
        )
        while True:
            data, peer = sock.recvfrom(MAX_DATAGRAM_SIZE)
            arrival_timestamp = datetime.now(timezone.utc).isoformat()
            try:
                message = parse_datagram(data)
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                print(
                    f"{arrival_timestamp} ignored invalid datagram from "
                    f"{peer[0]}:{peer[1]}: {error}",
                    flush=True,
                )
                continue
            if message.get("type") not in {"data", "bench"}:
                print(
                    f"{arrival_timestamp} ignored unknown packet type from "
                    f"{peer[0]}:{peer[1]}",
                    flush=True,
                )
                continue
            sequence = message.get("seq")
            if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 1:
                print(
                    f"{arrival_timestamp} ignored invalid sequence from "
                    f"{peer[0]}:{peer[1]}",
                    flush=True,
                )
                continue

            datagrams_received += 1
            print(
                f"{arrival_timestamp} from {peer[0]}:{peer[1]} "
                f"seq={sequence} payload={data.decode('utf-8', errors='replace')}",
                flush=True,
            )

            first_arrival = sequence not in unique_arrivals
            unique_arrivals.add(sequence)
            if first_arrival and len(dropped_sequences) < args.drop_first:
                dropped_sequences.add(sequence)
                print(
                    f"  simulated application drop for first arrival seq={sequence}",
                    flush=True,
                )
                continue

            if sequence in accepted_sequence_set:
                duplicates += 1
            else:
                accepted_sequences.append(sequence)
                accepted_sequence_set.add(sequence)

            if args.ack:
                ack_type = "bench_ack" if message["type"] == "bench" else "ack"
                ack = {"type": ack_type, "seq": sequence}
                if "run_id" in message:
                    ack["run_id"] = message["run_id"]
                if isinstance(message.get("attempt"), int):
                    ack["attempt"] = message["attempt"]
                sock.sendto(json_bytes(ack), peer)
    except KeyboardInterrupt:
        print("\nReceiver stopped by user.")
    finally:
        sock.close()
        missing = sorted(set(range(1, args.count + 1)) - accepted_sequence_set)
        out_of_order = sum(
            current < previous
            for previous, current in zip(accepted_sequences, accepted_sequences[1:])
        )
        loss_count = len(missing)
        loss_percent = loss_count / args.count * 100 if args.count else 0
        print("\nUDP Receiver Summary")
        print("--------------------")
        print(f"Total Datagrams Received : {datagrams_received}")
        print(f"Unique Sequences         : {len(accepted_sequence_set)}/{args.count}")
        print(f"Packet Loss              : {loss_count} ({loss_percent:.2f}%)")
        print(f"Duplicate Count          : {duplicates}")
        print(f"Out-of-Order Count       : {out_of_order}")
        print(f"Missing Sequences        : {missing or 'none'}")
        if dropped_sequences:
            print(f"First-arrival drops      : {sorted(dropped_sequences)}")


def out_of_order_count(sequences):
    return sum(current < previous for previous, current in zip(sequences, sequences[1:]))


def send_packets(
    host,
    port,
    count,
    interval_ms,
    ack,
    retries,
    ack_timeout,
    progress=None,
    run_id=None,
    message_type="bench",
):
    sent_sequences = []
    acknowledged_sequences = []
    rtts_ms = []
    total_attempts = 0
    errors = []
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if ack:
        sock.settimeout(ack_timeout)

    try:
        for sequence in range(1, count + 1):
            sent_sequences.append(sequence)
            acknowledged = False
            attempts_for_sequence = retries + 1 if ack else 1
            for attempt_number in range(1, attempts_for_sequence + 1):
                payload = {
                    "type": message_type,
                    "seq": sequence,
                    "attempt": attempt_number,
                    "ts": time.perf_counter(),
                    "msg": f"UDP test packet {sequence}",
                }
                if run_id is not None:
                    payload["run_id"] = run_id
                data = json_bytes(payload)
                if len(data) > MAX_DATAGRAM_SIZE:
                    raise ValueError("Encoded datagram exceeds the configured safe size")
                sent_at = time.perf_counter()
                try:
                    sock.sendto(data, (host, port))
                    total_attempts += 1
                except OSError as error:
                    errors.append(f"seq {sequence}: {error}")
                    break

                if not ack:
                    break

                while True:
                    try:
                        response, _ = sock.recvfrom(MAX_DATAGRAM_SIZE)
                    except socket.timeout:
                        break
                    except OSError as error:
                        errors.append(f"seq {sequence} ACK receive: {error}")
                        break
                    try:
                        ack_message = parse_datagram(response)
                    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                        continue
                    if (
                        ack_message.get("type")
                        == ("bench_ack" if message_type == "bench" else "ack")
                        and ack_message.get("seq") == sequence
                        and (
                            run_id is None
                            or ack_message.get("run_id") == run_id
                        )
                        and ack_message.get("attempt", attempt_number)
                        == attempt_number
                    ):
                        acknowledged = True
                        acknowledged_sequences.append(sequence)
                        rtts_ms.append((time.perf_counter() - sent_at) * 1000)
                        break
                if acknowledged:
                    break

            if progress is not None:
                progress(
                    {
                        "sent": len(sent_sequences),
                        "attempts": total_attempts,
                        "acks": len(acknowledged_sequences),
                        "ack_order": acknowledged_sequences[-MAX_COUNT:],
                        "rtts_ms": rtts_ms[-MAX_COUNT:],
                        "rtt_min_ms": min(rtts_ms) if rtts_ms else None,
                        "rtt_avg_ms": statistics.fmean(rtts_ms) if rtts_ms else None,
                        "rtt_max_ms": max(rtts_ms) if rtts_ms else None,
                    }
                )
            if interval_ms and sequence < count:
                time.sleep(interval_ms / 1000)
    finally:
        sock.close()

    missing_acks = sorted(set(sent_sequences) - set(acknowledged_sequences))
    loss_pct = len(missing_acks) / count * 100 if ack and count else None
    result = {
        "sent": len(sent_sequences),
        "attempts": total_attempts,
        "acks": len(acknowledged_sequences),
        "ack_order": acknowledged_sequences,
        "rtts_ms": rtts_ms,
        "missing": missing_acks,
        "loss_pct": loss_pct,
        "out_of_order": out_of_order_count(acknowledged_sequences),
        "rtt_min_ms": min(rtts_ms) if rtts_ms else None,
        "rtt_avg_ms": statistics.fmean(rtts_ms) if rtts_ms else None,
        "rtt_max_ms": max(rtts_ms) if rtts_ms else None,
        "errors": errors,
    }
    return result


def sender(args):
    started = time.perf_counter()
    result = send_packets(
        args.host,
        args.port,
        args.count,
        args.interval,
        args.ack,
        args.retries,
        args.ack_timeout,
    )
    elapsed_ms = (time.perf_counter() - started) * 1000
    print("\nUDP Sender Summary")
    print("------------------")
    print(f"Target                   : {args.host}:{args.port}")
    print(f"Packets Sent             : {result['sent']}/{args.count}")
    print(f"Total Send Attempts      : {result['attempts']}")
    print(f"ACKs Received            : {result['acks']}/{args.count}")
    if result["loss_pct"] is not None:
        print(f"Unacknowledged Loss      : {result['loss_pct']:.2f}%")
    else:
        print("Unacknowledged Loss      : not measured (run with --ack)")
    print(f"ACK Order Out-of-Order   : {result['out_of_order']}")
    if result["rtt_avg_ms"] is not None:
        print(
            "RTT min/avg/max (ms)     : "
            f"{result['rtt_min_ms']:.3f}/"
            f"{result['rtt_avg_ms']:.3f}/"
            f"{result['rtt_max_ms']:.3f}"
        )
    else:
        print("RTT min/avg/max (ms)     : unavailable (no ACKs)")
    print(f"Elapsed Time             : {elapsed_ms:.2f} ms")
    if result["errors"]:
        print("Socket Errors            : " + "; ".join(result["errors"]))


def request_json(url, token, payload=None):
    body = None if payload is None else json_bytes(payload)
    headers = {"X-UDP-Test-Agent-Token": token}
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=body, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Web agent request failed ({error.code}): {detail}") from error


def agent(args):
    token = args.token or os.environ.get(
        "UDP_TEST_AGENT_TOKEN",
        os.environ.get("UDP_CHAT_AGENT_TOKEN", os.environ.get("UDP_CHAT_TOKEN")),
    )
    if not token:
        raise ValueError("Set UDP_TEST_AGENT_TOKEN or provide --token")
    server_url = args.server_url.rstrip("/")
    if not server_url.startswith("https://") and not server_url.startswith(
        ("http://localhost", "http://127.0.0.1")
    ):
        raise ValueError("The web agent requires HTTPS outside localhost")
    poll_url = f"{server_url}/api/udp-test/agent/next"
    report_url = f"{server_url}/api/udp-test/agent/report"
    print(f"UDP test agent polling {server_url}; press Ctrl+C to stop.")
    while True:
        try:
            response = request_json(poll_url, token)
            job = response.get("run")
            if not job:
                time.sleep(AGENT_POLL_SECONDS)
                continue
            run_id = job["id"]
            if job["host"] != args.host or job["port"] != args.port:
                request_json(
                    report_url,
                    token,
                    {
                        "run_id": run_id,
                        "status": "error",
                        "error": (
                            "Queued destination does not match the agent's "
                            f"configured allowlist {args.host}:{args.port}"
                        ),
                    },
                )
                continue

            def report_progress(progress):
                request_json(
                    report_url,
                    token,
                    {"run_id": run_id, "status": "running", **progress},
                )

            try:
                result = send_packets(
                    args.host,
                    args.port,
                    job["count"],
                    job["interval_ms"],
                    True,
                    job["retries"],
                    job["ack_timeout"],
                    progress=report_progress,
                    run_id=run_id,
                )
                request_json(
                    report_url,
                    token,
                    {
                        "run_id": run_id,
                        "status": "complete",
                        **result,
                        "ack_order": result.get("ack_order", []),
                        "rtts_ms": result.get("rtts_ms", []),
                    },
                )
            except Exception as error:
                request_json(
                    report_url,
                    token,
                    {"run_id": run_id, "status": "error", "error": str(error)[:200]},
                )
                raise
        except KeyboardInterrupt:
            print("\nUDP test agent stopped.")
            return
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            print(f"Agent error: {error}", file=sys.stderr, flush=True)
            time.sleep(AGENT_POLL_SECONDS)


def chat_agent(args, stop_event=None):
    token = args.token or os.environ.get(
        "UDP_CHAT_AGENT_TOKEN",
        os.environ.get("UDP_TEST_AGENT_TOKEN", os.environ.get("UDP_CHAT_TOKEN")),
    )
    if not token:
        raise ValueError("Set UDP_CHAT_AGENT_TOKEN or provide --token")
    server_url = args.server_url.rstrip("/")
    if not server_url.startswith("https://") and not server_url.startswith(
        ("http://localhost", "http://127.0.0.1")
    ):
        raise ValueError("The UDP chat agent requires HTTPS outside localhost")

    pending_url = (
        f"{server_url}/api/udp-chat/agent/pending"
        f"?username={urllib.parse.quote(args.username)}"
    )
    incoming_url = f"{server_url}/api/udp-chat/agent/incoming"
    bench_next_url = f"{server_url}/api/udp-test/agent/next"
    bench_report_url = f"{server_url}/api/udp-test/agent/report"
    poll_interval = 0.25
    last_auth = 0.0
    udp_enabled = False
    print(
        f"UDP chat agent for {args.username} -> {args.host}:{args.port}; "
        "press Ctrl+C to stop.",
        flush=True,
    )

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as chat_socket:
        chat_socket.settimeout(0.1)

        def send_auth():
            chat_socket.sendto(
                json_bytes({"type": "auth", "username": args.username}),
                (args.host, args.port),
            )

        try:
            while stop_event is None or not stop_event.is_set():
                try:
                    now = time.monotonic()
                    if udp_enabled and now - last_auth >= 20:
                        send_auth()
                        last_auth = now

                    for command in request_json(pending_url, token).get("commands", []):
                        command_type = command.get("type")
                        if command_type == "auth":
                            udp_enabled = True
                            send_auth()
                            last_auth = time.monotonic()
                        elif command_type == "quit":
                            udp_enabled = False
                            chat_socket.sendto(
                                json_bytes({"type": "quit"}),
                                (args.host, args.port),
                            )
                        elif command_type == "chat":
                            if not udp_enabled:
                                continue
                            chat_socket.sendto(
                                json_bytes(
                                    {
                                        "type": "chat",
                                        "target": command.get("target", "all"),
                                        "content": command.get("content", ""),
                                    }
                                ),
                                (args.host, args.port),
                            )

                    bench_job = request_json(bench_next_url, token).get("run")
                    if bench_job:
                        run_id = bench_job["id"]
                        if bench_job["host"] != args.host or bench_job["port"] != args.port:
                            request_json(
                                bench_report_url,
                                token,
                                {
                                    "run_id": run_id,
                                    "status": "error",
                                    "error": (
                                        "Benchmark target does not match the chat "
                                        f"agent allowlist {args.host}:{args.port}"
                                    ),
                                },
                            )
                        else:
                            def report_progress(progress):
                                request_json(
                                    bench_report_url,
                                    token,
                                    {"run_id": run_id, "status": "running", **progress},
                                )

                            try:
                                result = send_packets(
                                    args.host,
                                    args.port,
                                    bench_job["count"],
                                    bench_job["interval_ms"],
                                    True,
                                    bench_job["retries"],
                                    bench_job["ack_timeout"],
                                    progress=report_progress,
                                    run_id=run_id,
                                )
                                request_json(
                                    bench_report_url,
                                    token,
                                    {"run_id": run_id, "status": "complete", **result},
                                )
                            except Exception as error:
                                request_json(
                                    bench_report_url,
                                    token,
                                    {
                                        "run_id": run_id,
                                        "status": "error",
                                        "error": str(error)[:200],
                                    },
                                )
                                raise

                    try:
                        data, _ = chat_socket.recvfrom(MAX_DATAGRAM_SIZE)
                    except socket.timeout:
                        time.sleep(poll_interval)
                        continue

                    try:
                        message = parse_datagram(data)
                    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                        print(f"Ignored malformed UDP chat datagram: {data!r}")
                        continue
                    if message.get("type") == "chat" and udp_enabled:
                        request_json(
                            incoming_url,
                            token,
                            {"username": args.username, "message": message},
                        )
                    elif message.get("type") == "auth_challenge":
                        challenge = message.get("challenge")
                        if (
                            not udp_enabled
                            or message.get("username") != args.username
                            or not isinstance(challenge, str)
                        ):
                            continue
                        proof = hmac.new(
                            token.encode("utf-8"),
                            f"{args.username}:{challenge}".encode("utf-8"),
                            hashlib.sha256,
                        ).hexdigest()
                        chat_socket.sendto(
                            json_bytes(
                                {
                                    "type": "auth",
                                    "username": args.username,
                                    "proof": proof,
                                }
                            ),
                            (args.host, args.port),
                        )
                    elif message.get("type") == "auth_error":
                        udp_enabled = False
                        print(
                            "UDP authentication failed; check UDP_CHAT_AGENT_TOKEN "
                            "on the agent and cloud server.",
                            file=sys.stderr,
                            flush=True,
                        )
                except KeyboardInterrupt:
                    raise
                except (OSError, RuntimeError, ValueError, KeyError) as error:
                    print(f"UDP chat agent error: {error}", file=sys.stderr, flush=True)
                    time.sleep(1)
        except KeyboardInterrupt:
            print("\nUDP chat agent stopped.")
            try:
                chat_socket.sendto(json_bytes({"type": "quit"}), (args.host, args.port))
            except OSError:
                pass
        finally:
            if stop_event is not None and stop_event.is_set():
                try:
                    chat_socket.sendto(json_bytes({"type": "quit"}), (args.host, args.port))
                except OSError:
                    pass


def add_common_send_arguments(parser):
    parser.add_argument("--host", required=True, help="reachable receiver IP or DNS")
    parser.add_argument("--port", type=int, default=UDP_PORT)
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT)
    parser.add_argument(
        "--interval",
        type=float,
        default=10.0,
        help="delay between messages, in milliseconds (default: 10)",
    )
    parser.add_argument("--ack", action="store_true", help="wait for receiver ACKs")
    parser.add_argument(
        "--retries",
        type=int,
        default=0,
        help="retransmissions per packet when --ack is enabled (max 10)",
    )
    parser.add_argument(
        "--ack-timeout",
        type=float,
        default=DEFAULT_ACK_TIMEOUT,
        help="seconds to wait for each ACK",
    )


def main():
    parser = argparse.ArgumentParser(
        description="Standalone JSON/UTF-8 UDP sender and receiver."
    )
    subparsers = parser.add_subparsers(dest="mode", required=True)

    recv_parser = subparsers.add_parser("recv", help="listen until Ctrl+C")
    recv_parser.add_argument("--port", type=int, default=UDP_PORT)
    recv_parser.add_argument(
        "--count",
        type=int,
        default=DEFAULT_COUNT,
        help="expected sequence range, used for loss summary",
    )
    recv_parser.add_argument("--ack", action="store_true", help="ACK each accepted datagram")
    recv_parser.add_argument(
        "--drop-first",
        type=int,
        default=0,
        help="discard the first arrival for the first N unique sequences",
    )
    recv_parser.set_defaults(run=receiver)

    send_parser = subparsers.add_parser("send", help="send numbered JSON datagrams")
    add_common_send_arguments(send_parser)
    send_parser.set_defaults(run=sender)

    agent_parser = subparsers.add_parser(
        "agent",
        help="poll the web app for UI-triggered tests and send from this computer",
    )
    agent_parser.add_argument("--server-url", required=True, help="web app HTTPS URL")
    agent_parser.add_argument(
        "--host",
        required=True,
        help="fixed allowlisted UDP receiver host configured for this agent",
    )
    agent_parser.add_argument("--port", type=int, default=UDP_PORT)
    agent_parser.add_argument("--token", help="agent token (or UDP_TEST_AGENT_TOKEN)")
    agent_parser.set_defaults(run=agent)

    chat_agent_parser = subparsers.add_parser(
        "chat-agent",
        help="bridge browser chat to the cloud using real UDP datagrams",
    )
    chat_agent_parser.add_argument("--server-url", required=True, help="chat app HTTPS URL")
    chat_agent_parser.add_argument("--host", required=True, help="cloud UDP chat server host")
    chat_agent_parser.add_argument("--username", required=True, help="chat username")
    chat_agent_parser.add_argument("--port", type=int, default=UDP_PORT)
    chat_agent_parser.add_argument(
        "--token",
        help="agent token (or UDP_CHAT_AGENT_TOKEN environment variable)",
    )
    chat_agent_parser.set_defaults(run=chat_agent)

    args = parser.parse_args()
    if args.mode in {"recv", "send", "agent", "chat-agent"} and not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if args.mode == "recv":
        if not 1 <= args.count <= MAX_COUNT:
            parser.error(f"--count must be between 1 and {MAX_COUNT}")
        if not 0 <= args.drop_first <= args.count:
            parser.error("--drop-first must be between 0 and --count")
    if args.mode == "send":
        if not 1 <= args.count <= MAX_COUNT:
            parser.error(f"--count must be between 1 and {MAX_COUNT}")
        if not 0 <= args.retries <= MAX_RETRIES:
            parser.error(f"--retries must be between 0 and {MAX_RETRIES}")
        if not 0 <= args.interval <= MAX_INTERVAL_MS:
            parser.error(f"--interval must be between 0 and {MAX_INTERVAL_MS} ms")
        if args.ack_timeout <= 0:
            parser.error("--ack-timeout must be greater than zero")
    args.run(args)


if __name__ == "__main__":
    main()
