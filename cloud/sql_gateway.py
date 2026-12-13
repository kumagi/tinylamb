"""PostgreSQL v3 Simple Query endpoint with an S3 durability boundary."""

import hmac
import os
import select
import socket
import socketserver
import struct
import time
import uuid
from contextlib import ExitStack

import control
from pglast import ast, parse_sql
from psycopg import pq

INT = struct.Struct("!I")
MAX_MESSAGE = 4 * 1024 * 1024
HANDSHAKE_TIMEOUT = float(os.environ.get("CLOUD_SQL_HANDSHAKE_TIMEOUT", "30"))
IDLE_TIMEOUT = float(os.environ.get("CLOUD_SQL_IDLE_TIMEOUT", "3600"))
STATEMENT_TIMEOUT = float(os.environ.get("CLOUD_SQL_STATEMENT_TIMEOUT", "300"))


class GatewayRejection(ValueError):
    """Statement rejected by the gateway before reaching the backend engine."""

    def __init__(self, message, code="XX000"):
        super().__init__(message)
        self.code = code


def _is_readonly_select(node):
    if not isinstance(node, ast.SelectStmt) or node.intoClause is not None:
        return False
    if node.withClause is not None:
        for cte in node.withClause.ctes or ():
            if not _is_readonly_select(getattr(cte, "ctequery", None)):
                return False
    if node.larg is not None and not _is_readonly_select(node.larg):
        return False
    if node.rarg is not None and not _is_readonly_select(node.rarg):
        return False
    return True


def read(sock, size):
    pieces = bytearray()
    while len(pieces) < size:
        chunk = sock.recv(size - len(pieces))
        if not chunk:
            raise EOFError
        pieces.extend(chunk)
    return bytes(pieces)


def body(sock):
    n = INT.unpack(read(sock, 4))[0]
    if not 4 <= n <= MAX_MESSAGE:
        raise ValueError("invalid message length")
    return read(sock, n - 4)


def frame(kind, payload=b""):
    return kind + INT.pack(4 + len(payload)) + payload


def error(message, code="XX000"):
    return frame(
        b"E",
        b"SERROR\0C" + code.encode() + b"\0M" + str(message).encode()[:4096] + b"\0\0",
    )


def row_desc_frame(result):
    desc = bytearray(struct.pack("!H", result.nfields))
    for i in range(result.nfields):
        desc += (
            result.fname(i)
            + b"\0"
            + struct.pack(
                "!IhIhih", 0, 0, result.ftype(i), result.fsize(i), result.fmod(i), 0
            )
        )
    return frame(b"T", desc)


def data_row_frame(result, row_index=0):
    values = bytearray(struct.pack("!H", result.nfields))
    for c in range(result.nfields):
        v = result.get_value(row_index, c)
        values += struct.pack("!i", -1 if v is None else len(v))
        if v is not None:
            values += v
    return frame(b"D", values)


def result_frames(result):
    if result.status == pq.ExecStatus.FATAL_ERROR:
        return error(
            result.error_message.decode(errors="replace"),
            (result.error_field(pq.DiagnosticField.SQLSTATE) or b"XX000").decode(),
        )
    if result.status == pq.ExecStatus.EMPTY_QUERY:
        return frame(b"I")
    if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
        raise ValueError("unsupported query result")
    output = bytearray()
    if result.nfields:
        output += row_desc_frame(result)
        for r in range(result.ntuples):
            output += data_row_frame(result, r)
    return bytes(output) + frame(b"C", result.command_status + b"\0")


class Session:
    def __init__(self, branch, route):
        self.route = route
        self.branch = branch
        self.active = None
        self.status = b"I"
        self.dirty = False

    def close(self, exc=None):
        if self.active:
            active, self.active = self.active, None
            active.__exit__(type(exc) if exc else None, exc, None)
        self.status = b"I"
        self.dirty = False

    def _validate(self, query):
        try:
            statements = parse_sql(query)
        except Exception as exc:
            raise GatewayRejection(str(exc), "42601") from exc
        if len(statements) > 1:
            raise GatewayRejection("send one SQL statement per request", "0A000")
        node = statements[0].stmt if statements else None
        select = _is_readonly_select(node)
        if isinstance(
            node,
            (
                ast.PrepareStmt,
                ast.DeallocateStmt,
                ast.ExecuteStmt,
                ast.VariableSetStmt,
            ),
        ) or (
            isinstance(node, ast.CreateStmt) and node.relation.relpersistence == "t"
        ):
            raise GatewayRejection(
                "session-scoped SQL is unavailable on transaction compute", "0A000"
            )
        if self.row["readonly"] and not select:
            raise GatewayRejection("preview accepts SELECT only", "25006")
        return node, select

    def _wait_for_result(self, conn, deadline, client_sock=None):
        """Wait until libpq has a result ready without blocking past deadline or client EOF."""
        sock_fd = getattr(conn, "socket", -1)
        if not callable(getattr(conn, "is_busy", None)) or sock_fd is None or sock_fd < 0:
            return
        conn.consume_input()
        watch_client = client_sock
        while conn.is_busy():
            wait = 0.5
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("statement timeout")
                wait = min(wait, remaining)
            rlist = [sock_fd]
            if watch_client is not None:
                rlist.append(watch_client)
            ready, _, _ = select.select(rlist, [], [], wait)
            if watch_client is not None and watch_client in ready:
                try:
                    peek = watch_client.recv(1, socket.MSG_PEEK)
                except OSError as exc:
                    raise EOFError("client disconnected") from exc
                if not peek:
                    raise EOFError("client disconnected")
                watch_client = None
            if sock_fd in ready:
                conn.consume_input()

    def _run_stream(self, query, on_result, client_sock=None, timeout=None):
        if not self.active:
            active = ExitStack()
            self.db, self.row, self.engine = active.enter_context(
                control.workspace(self.branch, self.route)
            )
            self.active = active
        try:
            # One command per Q makes every successful autocommit a selectable point.
            node, select_only = self._validate(query)
            if self.row["readonly"]:
                r = self.engine.conn.exec_(b"BEGIN READ ONLY")
                if r.status == pq.ExecStatus.FATAL_ERROR:
                    raise ValueError("engine could not start read-only transaction")
            self.dirty |= (
                node is not None
                and not select_only
                and not isinstance(node, ast.TransactionStmt)
            )
            eff_timeout = STATEMENT_TIMEOUT if timeout is None else timeout
            deadline = (
                time.monotonic() + eff_timeout
                if eff_timeout is not None and eff_timeout > 0
                else None
            )
            self.engine.conn.send_query(query.encode())
            self.engine.conn.set_single_row_mode()
            last_status = None
            last_command = b""
            while True:
                self._wait_for_result(self.engine.conn, deadline, client_sock=client_sock)
                res = self.engine.conn.get_result()
                if res is None:
                    break
                if res.status != pq.ExecStatus.SINGLE_TUPLE:
                    last_status = res.status
                    last_command = res.command_status or b""
                on_result(res)
            if self.row["readonly"]:
                self.engine.conn.exec_(b"ROLLBACK")
            status = self.engine.conn.transaction_status
            if status == pq.TransactionStatus.IDLE:
                if (
                    self.dirty
                    and last_status != pq.ExecStatus.FATAL_ERROR
                    and last_command != b"ROLLBACK"
                ):
                    control.publish(self.db, self.row, self.engine)
                self.close()
            elif status in (pq.TransactionStatus.INTRANS, pq.TransactionStatus.INERROR):
                self.status = b"T" if status == pq.TransactionStatus.INTRANS else b"E"
            else:
                raise RuntimeError("backend connection lost")
        except GatewayRejection:
            if self.status == b"I":
                self.close()
            raise
        except Exception as exc:
            self.close(exc)
            raise

    def execute(self, query, emit=None, client_sock=None, timeout=None):
        buffered = None
        if emit is None:
            buffered = bytearray()
            emit = buffered.extend
        sent_desc = False
        final_frame = b""

        def on_result(res):
            nonlocal sent_desc, final_frame
            if res.status == pq.ExecStatus.SINGLE_TUPLE:
                if not sent_desc:
                    emit(row_desc_frame(res))
                    sent_desc = True
                emit(data_row_frame(res, 0))
            elif res.status == pq.ExecStatus.TUPLES_OK:
                if not sent_desc and res.nfields:
                    emit(row_desc_frame(res))
                    sent_desc = True
                for r in range(res.ntuples):
                    emit(data_row_frame(res, r))
                final_frame = frame(b"C", res.command_status + b"\0")
            elif res.status == pq.ExecStatus.COMMAND_OK:
                final_frame = frame(b"C", res.command_status + b"\0")
            elif res.status == pq.ExecStatus.EMPTY_QUERY:
                final_frame = frame(b"I")
            elif res.status == pq.ExecStatus.FATAL_ERROR:
                final_frame = error(
                    res.error_message.decode(errors="replace"),
                    (res.error_field(pq.DiagnosticField.SQLSTATE) or b"XX000").decode(),
                )
            else:
                raise ValueError("unsupported query result")

        self._run_stream(query, on_result, client_sock=client_sock, timeout=timeout)
        if buffered is not None:
            return bytes(buffered) + final_frame
        return final_frame

    def execute_rows(self, query, limit=200):
        columns = []
        rows = []
        tag = ""
        total = 0
        fatal_error = None

        def on_result(res):
            nonlocal columns, tag, total, fatal_error
            if res.status == pq.ExecStatus.FATAL_ERROR:
                fatal_error = res.error_message.decode(errors="replace")
                return
            if res.status == pq.ExecStatus.SINGLE_TUPLE:
                if not columns and res.nfields:
                    columns = [res.fname(i).decode() for i in range(res.nfields)]
                total += 1
                if len(rows) < limit:
                    rows.append(
                        [
                            v.decode(errors="replace") if v is not None else None
                            for v in (res.get_value(0, c) for c in range(res.nfields))
                        ]
                    )
                return
            if res.status in (pq.ExecStatus.TUPLES_OK, pq.ExecStatus.COMMAND_OK):
                if not columns and res.nfields:
                    columns = [res.fname(i).decode() for i in range(res.nfields)]
                for r in range(res.ntuples):
                    total += 1
                    if len(rows) < limit:
                        rows.append(
                            [
                                v.decode(errors="replace") if v is not None else None
                                for v in (
                                    res.get_value(r, c) for c in range(res.nfields)
                                )
                            ]
                        )
                tag = (res.command_status or b"").decode()

        self._run_stream(query, on_result, client_sock=client_sock, timeout=timeout)
        if fatal_error is not None:
            raise ValueError(fatal_error)
        return {"columns": columns, "rows": rows, "tag": tag, "total": total}


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        sock = self.request
        sock.settimeout(HANDSHAKE_TIMEOUT)
        session = None
        try:
            initial = body(sock)
            if initial != struct.pack("!I", 80877103):
                return
            sock.sendall(b"S")
            sock = self.server.tls.wrap_socket(sock, server_side=True)
            initial = body(sock)
            if initial[:4] != INT.pack(196608):
                return
            fields = initial[4:].rstrip(b"\0").split(b"\0")
            attrs = dict(zip(fields[::2], fields[1::2]))
            sock.sendall(frame(b"R", INT.pack(3)))
            if (
                attrs.get(b"user") != b"cloud"
                or read(sock, 1) != b"p"
                or not hmac.compare_digest(body(sock), self.server.password + b"\0")
            ):
                sock.sendall(error("authentication failed", "28P01"))
                return
            route = uuid.UUID(attrs[b"database"].decode())
            with control.connect() as db:
                branch = control.one(
                    db, "select id,host from branch where route=%s", (route,)
                )
                if not branch["host"]:
                    raise ValueError("endpoint is stopped")
            sock.sendall(
                frame(b"R", INT.pack(0))
                + frame(b"S", b"server_version\x0015.0\x00")
                + frame(b"S", b"client_encoding\x00UTF8\x00")
                + frame(b"Z", b"I")
            )
            sock.settimeout(IDLE_TIMEOUT if IDLE_TIMEOUT > 0 else None)
            session = Session(branch["id"], route)
            while True:
                try:
                    kind = read(sock, 1)
                    data = body(sock)
                except TimeoutError:
                    code = "25P03" if session.status != b"I" else "57P01"
                    try:
                        sock.sendall(error("idle connection timeout", code))
                    except OSError:
                        pass
                    break
                if kind == b"X":
                    break
                if kind != b"Q":
                    sock.sendall(error("Simple Query protocol required", "0A000"))
                    break
                was_in_transaction = session.status != b"I"
                try:
                    output = session.execute(
                        data.removesuffix(b"\0").decode(),
                        emit=sock.sendall,
                        client_sock=sock,
                    )
                except GatewayRejection as exc:
                    sock.sendall(error(exc, exc.code) + frame(b"Z", session.status))
                    continue
                except TimeoutError as exc:
                    output = error(exc, "57014")
                    if was_in_transaction:
                        sock.sendall(output)
                        break
                except EOFError:
                    break
                except Exception as exc:  # noqa: BLE001 - translate failure at the wire boundary.
                    output = error(exc)
                    if was_in_transaction:
                        sock.sendall(output)
                        break
                sock.sendall(output + frame(b"Z", session.status))
        except (EOFError, OSError):
            pass
        except Exception as exc:  # noqa: BLE001 - close a failed handshake.
            try:
                sock.sendall(error(exc))
            except OSError:
                pass
        finally:
            if session:
                session.close(RuntimeError("client disconnected"))
            sock.close()


class Gateway(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
