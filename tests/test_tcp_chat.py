"""Automated framing unit tests and multi-client TCP integration tests."""

from __future__ import annotations

import asyncio
import json
import socket
import struct
import unittest

from tcp_chat.framing import (
    FrameTooLargeError,
    MalformedFrameError,
    NDJSONDecoder,
    encode_frame,
    validate_text,
    validate_username,
)
from tcp_chat.server import TCPChatServer


class TestNDJSONFraming(unittest.TestCase):
    def test_split_one_byte_at_a_time_with_emoji(self) -> None:
        decoder = NDJSONDecoder()
        raw = encode_frame({"type": "msg", "text": "Hello 🚀🔥"})
        frames = []
        for byte in raw:
            frames.extend(decoder.feed(bytes([byte])))
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0]["text"], "Hello 🚀🔥")

    def test_combined_and_partial_1_5_frames(self) -> None:
        decoder = NDJSONDecoder()
        f1 = encode_frame({"type": "ping", "t": 1})
        f2 = encode_frame({"type": "msg", "text": "second"})
        half = len(f2) // 2

        out1 = decoder.feed(f1 + f2[:half])
        self.assertEqual(out1, [{"type": "ping", "t": 1}])

        out2 = decoder.feed(f2[half:])
        self.assertEqual(out2, [{"type": "msg", "text": "second"}])

    def test_crlf_accepted(self) -> None:
        decoder = NDJSONDecoder()
        frames = decoder.feed(b'{"type":"list"}\r\n')
        self.assertEqual(frames, [{"type": "list"}])

    def test_invalid_json_raises(self) -> None:
        decoder = NDJSONDecoder()
        with self.assertRaises(MalformedFrameError):
            decoder.feed(b"{bad json\n")

    def test_oversize_frame_raises(self) -> None:
        decoder = NDJSONDecoder(max_line_bytes=64)
        with self.assertRaises(FrameTooLargeError):
            decoder.feed(b"x" * 65)

    def test_validation_helpers(self) -> None:
        self.assertTrue(validate_username("Jason_423"))
        self.assertFalse(validate_username("a"))
        self.assertFalse(validate_username("bad name!"))
        self.assertTrue(validate_text("hi")[0])
        self.assertFalse(validate_text("   ")[0])
        self.assertFalse(validate_text("a" * 1001)[0])


class TestTCPChatServerIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.server = TCPChatServer(host="127.0.0.1", port=0, idle_timeout=30.0)
        await self.server.start()
        self.port = self.server.bound_port

    async def asyncTearDown(self) -> None:
        await self.server.shutdown()

    async def _connect_and_hello(
        self, name: str
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, dict]:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(encode_frame({"type": "hello", "username": name}))
        await writer.drain()
        raw = await asyncio.wait_for(reader.readline(), timeout=3.0)
        welcome = json.loads(raw.decode("utf-8"))
        return reader, writer, welcome

    async def test_three_clients_group_dm_and_reconnect(self) -> None:
        r1, w1, wel1 = await self._connect_and_hello("Alice")
        r2, w2, wel2 = await self._connect_and_hello("Bob")
        _ = await asyncio.wait_for(r1.readline(), timeout=3.0)  # joined Bob
        r3, w3, wel3 = await self._connect_and_hello("Carol")
        _ = await asyncio.wait_for(r1.readline(), timeout=3.0)  # joined Carol
        _ = await asyncio.wait_for(r2.readline(), timeout=3.0)  # joined Carol

        self.assertEqual(wel1["type"], "welcome")
        self.assertEqual(wel2["type"], "welcome")
        self.assertEqual(sorted(wel3["users"]), ["Alice", "Bob", "Carol"])

        # Group message split across two TCP writes
        split_msg = encode_frame({"type": "msg", "text": "Split TCP 🚀"})
        mid = len(split_msg) // 2
        w1.write(split_msg[:mid])
        await w1.drain()
        await asyncio.sleep(0.02)
        w1.write(split_msg[mid:])
        await w1.drain()

        for r in (r1, r2, r3):
            msg = json.loads((await asyncio.wait_for(r.readline(), timeout=3.0)).decode())
            self.assertEqual(msg["type"], "msg")
            self.assertEqual(msg["text"], "Split TCP 🚀")

        # Direct message from Alice to Carol (Bob should not receive it)
        w1.write(encode_frame({"type": "dm", "to": "Carol", "text": "secret"}))
        await w1.drain()
        dm_carol = json.loads((await asyncio.wait_for(r3.readline(), timeout=3.0)).decode())
        dm_alice = json.loads((await asyncio.wait_for(r1.readline(), timeout=3.0)).decode())
        self.assertEqual(dm_carol["type"], "dm")
        self.assertEqual(dm_alice["text"], "secret")

        # Bob disconnects politely (bye -> FIN) and reconnects while Alice & Carol stay connected
        w2.write(encode_frame({"type": "bye"}))
        await w2.drain()
        w2.close()
        await w2.wait_closed()

        left1 = json.loads((await asyncio.wait_for(r1.readline(), timeout=3.0)).decode())
        left3 = json.loads((await asyncio.wait_for(r3.readline(), timeout=3.0)).decode())
        self.assertEqual(left1["type"], "left")
        self.assertEqual(left1["reason"], "bye")
        self.assertEqual(left3["username"], "Bob")

        # Reconnect Bob
        r2_new, w2_new, wel2_new = await self._connect_and_hello("Bob")
        self.assertEqual(wel2_new["type"], "welcome")
        self.assertEqual(len(wel2_new["history"]), 1)

        for w in (w1, w2_new, w3):
            w.close()
            await w.wait_closed()

    async def test_abrupt_rst_and_malformed_input_resilience(self) -> None:
        r1, w1, _ = await self._connect_and_hello("Alice")
        r2, w2, _ = await self._connect_and_hello("Crasher")
        _ = await asyncio.wait_for(r1.readline(), timeout=3.0)  # joined Crasher

        # Send malformed JSON -> server must reply error, not crash
        w1.write(b"{not-valid-json\n")
        await w1.drain()
        err = json.loads((await asyncio.wait_for(r1.readline(), timeout=3.0)).decode())
        self.assertEqual(err["type"], "error")
        self.assertEqual(err["code"], "malformed")

        # Crasher sends RST via SO_LINGER(1, 0)
        sock = w2.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        w2.transport.abort()

        left1 = json.loads((await asyncio.wait_for(r1.readline(), timeout=3.0)).decode())
        self.assertEqual(left1["type"], "left")
        self.assertEqual(left1["username"], "Crasher")
        self.assertIn(left1["reason"], ("connection_reset", "peer_fin", "socket_error"))

        w1.close()
        await w1.wait_closed()


if __name__ == "__main__":
    unittest.main()
