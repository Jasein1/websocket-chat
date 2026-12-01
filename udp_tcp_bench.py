"""Separate UDP vs TCP comparison tool (§4.1).

Subcommands:
  receiver  --proto udp|tcp --port 6001|6002 --label baseline
  sender    --proto udp|tcp --host 127.0.0.1 --port 6001|6002 --count 100 --interval 20 --pause 0 --label baseline
  summarize --dir bench_results
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import socket
import statistics
import time
from typing import Any, Dict, List

from tcp_chat.framing import NDJSONDecoder, encode_frame


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def run_udp_receiver(host: str, port: int, label: str) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((host, port))
    sock.settimeout(1.0)
    print(f"[UDP Receiver:{label}] listening on {host}:{port} (Ctrl+C to stop)")

    count = 0
    try:
        while True:
            try:
                data, addr = sock.recvfrom(4096)
            except socket.timeout:
                continue
            try:
                msg = json.loads(data.decode("utf-8"))
            except Exception:
                continue
            mtype = msg.get("type")
            if mtype == "data":
                count += 1
                sock.sendto(data, addr)
            elif mtype == "end":
                sock.sendto(data, addr)
                print(f"[UDP Receiver:{label}] end marker from {addr}, echoed={count}")
                count = 0
    except KeyboardInterrupt:
        print("\n[UDP Receiver] stopped.")
    finally:
        sock.close()


def run_tcp_receiver(host: str, port: int, label: str) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(4)
    srv.settimeout(1.0)
    print(f"[TCP Receiver:{label}] listening on {host}:{port} (Ctrl+C to stop)")

    try:
        while True:
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            decoder = NDJSONDecoder()
            count = 0
            try:
                while True:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    for frame in decoder.feed(chunk):
                        if frame.get("type") == "data":
                            count += 1
                            conn.sendall(encode_frame(frame))
                        elif frame.get("type") == "end":
                            conn.sendall(encode_frame(frame))
                            print(f"[TCP Receiver:{label}] end marker from {addr}, echoed={count}")
            except (ConnectionError, OSError):
                pass
            finally:
                conn.close()
    except KeyboardInterrupt:
        print("\n[TCP Receiver] stopped.")
    finally:
        srv.close()


def run_sender(
    proto: str,
    host: str,
    port: int,
    count: int,
    interval_ms: float,
    pause_sec: int,
    label: str,
    out_dir: str,
) -> Dict[str, Any]:
    os.makedirs(out_dir, exist_ok=True)
    rtts: List[float] = []
    received_seqs: List[int] = []
    out_of_order = 0
    max_seq_seen = 0
    duplicates = 0
    seen_seqs: set[int] = set()

    def record_echo(msg: Dict[str, Any], recv_ms: float) -> None:
        nonlocal out_of_order, max_seq_seen, duplicates
        if msg.get("type") != "data":
            return
        seq = int(msg["seq"])
        sent_ms = float(msg["sentAt"])
        rtts.append(max(0.0, recv_ms - sent_ms))
        received_seqs.append(seq)
        if seq in seen_seqs:
            duplicates += 1
        else:
            seen_seqs.add(seq)
        if seq < max_seq_seen:
            out_of_order += 1
        else:
            max_seq_seen = seq

    if proto == "udp":
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.05)
        if pause_sec > 0:
            for s in range(pause_sec, 0, -1):
                print(f"[UDP Sender] starting in {s}s (enable loss now if testing)...")
                time.sleep(1.0)

        t0 = time.perf_counter()
        for seq in range(1, count + 1):
            payload = json.dumps(
                {"type": "data", "seq": seq, "sentAt": time.perf_counter() * 1000.0},
                separators=(",", ":"),
            ).encode("utf-8")
            sock.sendto(payload, (host, port))
            # Drain any ready echoes between sends
            while True:
                try:
                    data, _ = sock.recvfrom(4096)
                    record_echo(json.loads(data.decode("utf-8")), time.perf_counter() * 1000.0)
                except socket.timeout:
                    break
                except Exception:
                    break
            if interval_ms > 0:
                time.sleep(interval_ms / 1000.0)

        # Send end marker several times for UDP and wait briefly for stragglers
        end_payload = json.dumps({"type": "end"}, separators=(",", ":")).encode("utf-8")
        for _ in range(3):
            sock.sendto(end_payload, (host, port))
            time.sleep(0.02)

        idle_deadline = time.perf_counter() + 1.0
        while time.perf_counter() < idle_deadline:
            try:
                data, _ = sock.recvfrom(4096)
                msg = json.loads(data.decode("utf-8"))
                if msg.get("type") == "data":
                    record_echo(msg, time.perf_counter() * 1000.0)
            except socket.timeout:
                continue
            except Exception:
                continue
        total_ms = (time.perf_counter() - t0) * 1000.0
        sock.close()

    else:  # tcp
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((host, port))
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        print(f"[TCP Sender] connected to {host}:{port}")
        if pause_sec > 0:
            for s in range(pause_sec, 0, -1):
                print(f"[TCP Sender] starting in {s}s (enable loss now — handshake already complete)...")
                time.sleep(1.0)

        sock.settimeout(0.05)
        decoder = NDJSONDecoder()
        t0 = time.perf_counter()
        got_end = False

        for seq in range(1, count + 1):
            sock.sendall(
                encode_frame(
                    {"type": "data", "seq": seq, "sentAt": time.perf_counter() * 1000.0}
                )
            )
            while True:
                try:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    for frame in decoder.feed(chunk):
                        record_echo(frame, time.perf_counter() * 1000.0)
                except socket.timeout:
                    break
            if interval_ms > 0:
                time.sleep(interval_ms / 1000.0)

        sock.sendall(encode_frame({"type": "end"}))
        sock.settimeout(5.0)
        end_deadline = time.perf_counter() + 15.0
        while not got_end and time.perf_counter() < end_deadline:
            try:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                for frame in decoder.feed(chunk):
                    if frame.get("type") == "end":
                        got_end = True
                    else:
                        record_echo(frame, time.perf_counter() * 1000.0)
            except socket.timeout:
                break
        total_ms = (time.perf_counter() - t0) * 1000.0
        sock.close()

    missing = count - len(seen_seqs)
    summary: Dict[str, Any] = {
        "label": label,
        "proto": proto.upper(),
        "sent": count,
        "received": len(received_seqs),
        "unique": len(seen_seqs),
        "missing": missing,
        "duplicates": duplicates,
        "out_of_order": out_of_order,
        "min_rtt_ms": round(min(rtts), 3) if rtts else 0.0,
        "avg_rtt_ms": round(statistics.mean(rtts), 3) if rtts else 0.0,
        "p95_rtt_ms": round(percentile(rtts, 95), 3) if rtts else 0.0,
        "max_rtt_ms": round(max(rtts), 3) if rtts else 0.0,
        "total_ms": round(total_ms, 2),
    }

    stem = os.path.join(out_dir, f"{label}_{proto.lower()}")
    with open(stem + ".json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    with open(stem + ".csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary.keys()))
        writer.writeheader()
        writer.writerow(summary)

    print(json.dumps(summary, indent=2))
    return summary


def summarize_results(out_dir: str) -> None:
    files = sorted(glob.glob(os.path.join(out_dir, "*.json")))
    if not files:
        print(f"No JSON benchmark files found in {out_dir}")
        return
    rows = []
    for path in files:
        with open(path, "r", encoding="utf-8") as f:
            rows.append(json.load(f))

    headers = [
        "Label", "Proto", "Sent", "Unique", "Missing", "Dup",
        "Out-of-Order", "Avg RTT (ms)", "P95 RTT (ms)", "Max RTT (ms)"
    ]
    print("| " + " | ".join(headers) + " |")
    print("|" + "|".join(["---"] * len(headers)) + "|")
    for r in rows:
        print(
            f"| {r['label']} | {r['proto']} | {r['sent']} | {r['unique']} | "
            f"{r['missing']} | {r['duplicates']} | {r['out_of_order']} | "
            f"{r['avg_rtt_ms']} | {r['p95_rtt_ms']} | {r['max_rtt_ms']} |"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="UDP vs TCP Comparison Tool (§4.1)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_recv = sub.add_parser("receiver")
    p_recv.add_argument("--proto", choices=["udp", "tcp"], required=True)
    p_recv.add_argument("--host", default="0.0.0.0")
    p_recv.add_argument("--port", type=int, required=True)
    p_recv.add_argument("--label", default="baseline")

    p_send = sub.add_parser("sender")
    p_send.add_argument("--proto", choices=["udp", "tcp"], required=True)
    p_send.add_argument("--host", default="127.0.0.1")
    p_send.add_argument("--port", type=int, required=True)
    p_send.add_argument("--count", type=int, default=100)
    p_send.add_argument("--interval", type=float, default=20.0)
    p_send.add_argument("--pause", type=int, default=0)
    p_send.add_argument("--label", default="baseline")
    p_send.add_argument("--out-dir", default="bench_results")

    p_sum = sub.add_parser("summarize")
    p_sum.add_argument("--dir", default="bench_results")

    args = parser.parse_args()
    if args.cmd == "receiver":
        if args.proto == "udp":
            run_udp_receiver(args.host, args.port, args.label)
        else:
            run_tcp_receiver(args.host, args.port, args.label)
    elif args.cmd == "sender":
        run_sender(
            args.proto, args.host, args.port,
            args.count, args.interval, args.pause,
            args.label, args.out_dir,
        )
    elif args.cmd == "summarize":
        summarize_results(args.dir)


if __name__ == "__main__":
    main()
