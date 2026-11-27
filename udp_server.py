"""Run the standalone UDP listener independently of the web application."""

import signal
import threading

from udp_chat import start_udp_listener, stop_udp_listener


def main() -> None:
    shutdown = threading.Event()

    def request_shutdown(_signum, _frame) -> None:
        shutdown.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    start_udp_listener()
    try:
        shutdown.wait()
    except KeyboardInterrupt:
        print("\nStopping UDP listener.", flush=True)
    finally:
        stop_udp_listener()


if __name__ == "__main__":
    main()
