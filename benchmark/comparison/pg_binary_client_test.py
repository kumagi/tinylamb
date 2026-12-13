import socket
import struct
import threading
import unittest

import pg_binary_client as pbc


def _frame(tag: bytes, body: bytes) -> bytes:
    return tag + struct.pack("!I", 4 + len(body)) + body


def _make_client_with_server(server_fn, max_msg_bytes=None):
    srv, cli = socket.socketpair()
    t = threading.Thread(target=server_fn, args=(srv,), daemon=True)
    t.start()
    client = pbc.PgExtendedBinaryClient.__new__(pbc.PgExtendedBinaryClient)
    client.sock = cli
    client._buf = bytearray()
    client._pos = 0
    client._poisoned = False
    if max_msg_bytes is not None:
        client._max_msg_bytes = max_msg_bytes
    return client, t


class PgBinaryClientValidationTest(unittest.TestCase):
    def test_rejects_frame_length_below_four(self):
        def server(sock):
            try:
                sock.sendall(b"Z" + struct.pack("!I", 0))
            finally:
                sock.close()

        client, t = _make_client_with_server(server)
        try:
            with self.assertRaisesRegex(ValueError, "invalid PostgreSQL frame length"):
                client._next_msg()
        finally:
            client.sock.close()
            t.join(timeout=2)

    def test_rejects_frame_length_above_limit(self):
        def server(sock):
            try:
                sock.sendall(b"D" + struct.pack("!I", 1024))
            finally:
                sock.close()

        client, t = _make_client_with_server(server, max_msg_bytes=128)
        try:
            with self.assertRaisesRegex(ValueError, "exceeds limit"):
                client._next_msg()
        finally:
            client.sock.close()
            t.join(timeout=2)

    def test_rejects_negative_column_length_below_minus_one(self):
        def server(sock):
            try:
                sock.recv(4096)
                # RowDescription: 1 column (text oid=25)
                row_desc = struct.pack("!H", 1) + b"a\x00" + struct.pack("!IhIhih", 0, 0, 25, -1, -1, 1)
                # DataRow: 1 column with clen = -2
                bad_row = struct.pack("!Hi", 1, -2)
                sock.sendall(_frame(b"T", row_desc) + _frame(b"D", bad_row) + _frame(b"Z", b"I"))
            finally:
                sock.close()

        client, t = _make_client_with_server(server)
        try:
            with self.assertRaisesRegex(ValueError, "invalid DataRow column length"):
                client.query("SELECT 'a'")
        finally:
            t.join(timeout=2)

    def test_rejects_column_length_past_frame_end(self):
        def server(sock):
            try:
                sock.recv(4096)
                row_desc = struct.pack("!H", 1) + b"a\x00" + struct.pack("!IhIhih", 0, 0, 25, -1, -1, 1)
                bad_row = struct.pack("!Hi", 1, 99) + b"hi"
                sock.sendall(_frame(b"T", row_desc) + _frame(b"D", bad_row) + _frame(b"Z", b"I"))
            finally:
                sock.close()

        client, t = _make_client_with_server(server)
        try:
            with self.assertRaisesRegex(ValueError, "exceeds frame boundary"):
                client.query("SELECT 'a'")
        finally:
            t.join(timeout=2)

    def test_valid_datarow_with_null_and_text(self):
        def server(sock):
            try:
                sock.recv(4096)
                row_desc = (
                    struct.pack("!H", 2)
                    + b"a\x00" + struct.pack("!IhIhih", 0, 0, 25, -1, -1, 1)
                    + b"b\x00" + struct.pack("!IhIhih", 0, 0, 20, 8, -1, 1)
                )
                good_row = (
                    struct.pack("!H", 2)
                    + struct.pack("!i", -1)
                    + struct.pack("!iq", 8, 42)
                )
                sock.sendall(_frame(b"T", row_desc) + _frame(b"D", good_row) + _frame(b"Z", b"I"))
            finally:
                sock.close()

        client, t = _make_client_with_server(server)
        try:
            rows = client.query("SELECT NULL, 42")
            self.assertEqual(rows, [(None, 42)])
        finally:
            client.sock.close()
            t.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
