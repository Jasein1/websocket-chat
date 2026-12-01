"""Compare TCP and UDP message delivery on localhost.

The controlled-loss runs drop selected messages in the receiving application.
They do not emulate loss of IP packets on the network.
"""

import socket
import threading
import time
from statistics import median

HOST = "127.0.0.1"
TCP_PORT = 9991
UDP_PORT = 9992
NUM_MESSAGES = 100
SEND_INTERVAL_SECONDS = 0.002
UDP_IDLE_TIMEOUT_SECONDS = 0.5
UDP_ACK_TIMEOUT_SECONDS = 0.05
UDP_MAX_ATTEMPTS = 5
CONTROLLED_DROP_SEQUENCES = {10, 30, 50, 70, 90}


def encode_message(sequence):
    return f"{sequence}|{time.perf_counter_ns()}".encode("ascii")


def decode_message(data):
    sequence, sent_at_ns = data.decode("ascii").split("|", 1)
    return int(sequence), int(sent_at_ns)


def run_tcp_server(ready, result, drop_sequences):
    received_order = []
    latencies_ms = []
    dropped = []

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, TCP_PORT))
        server.listen(1)
        ready.set()
        connection, _ = server.accept()
        with connection:
            buffer = b""
            while len(received_order) + len(dropped) < NUM_MESSAGES:
                chunk = connection.recv(4096)
                if not chunk:
                    break
                buffer += chunk
                while b"\n" in buffer:
                    frame, buffer = buffer.split(b"\n", 1)
                    if not frame:
                        continue
                    sequence, sent_at_ns = decode_message(frame)
                    if sequence in drop_sequences:
                        dropped.append(sequence)
                    else:
                        received_order.append(sequence)
                        latencies_ms.append(
                            (time.perf_counter_ns() - sent_at_ns) / 1_000_000
                        )

    result.update(
        order=received_order,
        dropped=dropped,
        latencies_ms=latencies_ms,
        transport_frames=len(received_order) + len(dropped),
    )


def run_tcp_client():
    with socket.create_connection((HOST, TCP_PORT), timeout=5) as client:
        started_ns = time.perf_counter_ns()
        for sequence in range(1, NUM_MESSAGES + 1):
            client.sendall(encode_message(sequence) + b"\n")
            time.sleep(SEND_INTERVAL_SECONDS)
        client.shutdown(socket.SHUT_WR)
        return (time.perf_counter_ns() - started_ns) / 1_000_000


def run_udp_server(ready, result, drop_sequences, acknowledge, expected_count):
    received_order = []
    dropped_once = set()
    latencies_ms = []
    duplicates = 0

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
        server.bind((HOST, UDP_PORT))
        server.settimeout(UDP_IDLE_TIMEOUT_SECONDS)
        ready.set()
        while len(received_order) < expected_count:
            try:
                data, peer = server.recvfrom(1024)
            except socket.timeout:
                break

            if acknowledge and data.startswith(b"ACK|"):
                continue
            sequence, sent_at_ns = decode_message(data)

            if sequence in drop_sequences and sequence not in dropped_once:
                dropped_once.add(sequence)
                continue

            if sequence in received_order:
                duplicates += 1
            else:
                received_order.append(sequence)
                latencies_ms.append(
                    (time.perf_counter_ns() - sent_at_ns) / 1_000_000
                )
            if acknowledge:
                server.sendto(f"ACK|{sequence}".encode("ascii"), peer)

    result.update(
        order=received_order,
        dropped=sorted(dropped_once),
        latencies_ms=latencies_ms,
        duplicates=duplicates,
    )


def run_udp_client(acknowledge):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
        client.settimeout(UDP_ACK_TIMEOUT_SECONDS)
        started_ns = time.perf_counter_ns()
        attempts = 0
        recovered = []

        for sequence in range(1, NUM_MESSAGES + 1):
            if acknowledge:
                acknowledged = False
                for attempt in range(1, UDP_MAX_ATTEMPTS + 1):
                    attempts += 1
                    payload = encode_message(sequence)
                    client.sendto(payload, (HOST, UDP_PORT))
                    deadline = time.monotonic() + UDP_ACK_TIMEOUT_SECONDS
                    while time.monotonic() < deadline:
                        try:
                            ack, _ = client.recvfrom(1024)
                        except socket.timeout:
                            break
                        if ack == f"ACK|{sequence}".encode("ascii"):
                            acknowledged = True
                            if attempt > 1:
                                recovered.append(sequence)
                            break
                    if acknowledged:
                        break
                if not acknowledged:
                    raise TimeoutError(
                        f"UDP message {sequence} was not acknowledged after "
                        f"{UDP_MAX_ATTEMPTS} attempts"
                    )
            else:
                attempts += 1
                client.sendto(encode_message(sequence), (HOST, UDP_PORT))
            time.sleep(SEND_INTERVAL_SECONDS)

        return {
            "elapsed_ms": (time.perf_counter_ns() - started_ns) / 1_000_000,
            "attempts": attempts,
            "recovered": recovered,
        }


def run_test(protocol, controlled_loss=False, acknowledge=False):
    drop_sequences = CONTROLLED_DROP_SEQUENCES if controlled_loss else set()
    result = {}
    ready = threading.Event()

    if protocol == "TCP":
        server = threading.Thread(
            target=run_tcp_server, args=(ready, result, drop_sequences), daemon=True
        )
    else:
        expected_count = (
            NUM_MESSAGES
            if acknowledge
            else NUM_MESSAGES - len(drop_sequences)
        )
        server = threading.Thread(
            target=run_udp_server,
            args=(ready, result, drop_sequences, acknowledge, expected_count),
            daemon=True,
        )

    server.start()
    if not ready.wait(timeout=5):
        raise TimeoutError(f"{protocol} receiver did not become ready")

    if protocol == "TCP":
        elapsed_ms = run_tcp_client()
    else:
        client_result = run_udp_client(acknowledge)
        elapsed_ms = client_result["elapsed_ms"]
        result.update(
            attempts=client_result["attempts"],
            recovered=client_result["recovered"],
        )

    server.join(timeout=5)
    if server.is_alive():
        raise TimeoutError(f"{protocol} receiver did not finish")
    return result, elapsed_ms


def out_of_order_count(order):
    return sum(current < previous for previous, current in zip(order, order[1:]))


def print_results(name, protocol, result, elapsed_ms):
    order = result["order"]
    missing = sorted(set(range(1, NUM_MESSAGES + 1)) - set(order))
    latencies = result["latencies_ms"]
    print(f"\n{name}")
    print(f"  Application messages received: {len(order)}/{NUM_MESSAGES}")
    if protocol == "TCP":
        print(f"  Complete TCP frames read: {result['transport_frames']}")
    else:
        print(f"  UDP datagram send attempts: {result['attempts']}")
        print(f"  Duplicate datagrams observed: {result['duplicates']}")
    print(f"  Out-of-order transitions: {out_of_order_count(order)}")
    print(f"  Missing sequence numbers: {missing or 'none'}")
    print(f"  Receive order: {order}")
    print(f"  Sender elapsed time: {elapsed_ms:.2f} ms")
    if latencies:
        print(
            "  One-way localhost latency (mean/median/max): "
            f"{sum(latencies) / len(latencies):.3f}/"
            f"{median(latencies):.3f}/{max(latencies):.3f} ms"
        )
    if result.get("recovered"):
        print(f"  Recovered by UDP application retries: {result['recovered']}")
    elif result.get("dropped"):
        print(
            "  Receiver application deliberately discarded first arrivals: "
            f"{result['dropped']}"
        )
    else:
        print("  Observed recovery: none needed")


def main():
    print("TCP vs UDP localhost message benchmark")
    print(
        f"Messages per run: {NUM_MESSAGES}; pacing: "
        f"{SEND_INTERVAL_SECONDS * 1000:g} ms between messages"
    )
    print("Controlled loss: receiver application discards sequences 10, 30, 50, 70, 90.")

    runs = [
        ("TCP baseline", "TCP", False, False),
        ("UDP baseline (no acknowledgements)", "UDP", False, False),
        ("TCP controlled application drop", "TCP", True, False),
        ("UDP controlled application drop, no retries", "UDP", True, False),
        ("UDP controlled application drop, ACK/retry enabled", "UDP", True, True),
    ]
    for name, protocol, controlled_loss, acknowledge in runs:
        result, elapsed_ms = run_test(protocol, controlled_loss, acknowledge)
        print_results(name, protocol, result, elapsed_ms)

    print("\nInterpretation and limitations")
    print(
        "- TCP is an ordered byte stream, not a message protocol. The newline "
        "delimiter frames each application message; recv() can return partial "
        "messages or several messages together."
    )
    print(
        "- TCP retransmits lost transport segments while a connection remains "
        "usable, but after a connection failure it cannot guarantee whether the "
        "peer application received or processed the last data. Use application "
        "acknowledgements and idempotent retry for that certainty."
    )
    print(
        "- The controlled drops occur after the receiver reads a complete TCP "
        "frame or UDP datagram. This tests application-level loss handling, not "
        "TCP's transport retransmission. UDP's recovery here is explicitly "
        "implemented by this benchmark's ACK/retry layer."
    )
    print(
        "- These localhost measurements do not establish Internet throughput, "
        "typical latency, or universal loss/order behavior. Repeat runs and "
        "real network impairment are needed for broader conclusions."
        
    )
    print(
        "- This run does not create packet captures. A loopback capture filtered "
        "to ports 9991/9992 can verify TCP sequence/ACK behavior and UDP "
        "datagram counts; comparing sender- and receiver-side captures can "
        "locate network loss. Application-injected drops still appear in the "
        "receiver-side capture, so the capture alone cannot show that the "
        "application discarded a message."
    )


if __name__ == "__main__":
    main()
