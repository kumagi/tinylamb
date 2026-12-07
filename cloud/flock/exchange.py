"""Session-scoped, mutually authenticated worker-to-worker shuffle streams."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import socket
import ssl
import struct
import subprocess
from threading import Lock
from time import monotonic

import block_frames
from protocol import MAX_EXCHANGE, receive, send, send_rows
from tpch import PLANS, owner


class Exchange(ExitStack):
    def __init__(self, rank, size, host, root, timeout):
        super().__init__()
        self.rank = rank
        self.size = size
        self.timeout = timeout
        self.inputs = {}
        self.outputs = {}
        self.sockets = []
        self.aborted = False
        self.count_threshold = False
        self.group_shuffle = False
        self.binary_gather = size == 1
        self.endpoint = None
        if size == 1:
            return
        self.cert = root / "peer.crt"
        self.key = root / "peer.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "ec",
                        "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                        "-subj", f"/CN=flock-{rank}", "-days", "1",
                        "-keyout", self.key, "-out", self.cert],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.listener = self.enter_context(socket.create_server((host, 0), backlog=size))
        try:
            self.listener.settimeout(timeout)
            self.endpoint = dict(block_frames=1, group_blocks=1, count_threshold=1, host=host, port=self.listener.getsockname()[1],
                                 cert=self.cert.read_text())
        except BaseException:
            self.close()
            raise

    def connect(self, endpoints):
        if len(endpoints) != self.size or endpoints[self.rank] != self.endpoint:
            raise ValueError("incorrect worker topology")
        if self.size == 1:
            return
        self.binary_gather = all(e.get("block_frames") == 1 for e in endpoints)
        self.group_shuffle = self.binary_gather and all(e.get("group_blocks") == 1 for e in endpoints)
        self.count_threshold = all(e.get("count_threshold") == 1 for e in endpoints)
        certs = [ssl.PEM_cert_to_DER_cert(e["cert"]) for e in endpoints]
        if len(set(certs)) != self.size:
            raise ValueError("duplicate worker identity")

        def context(server):
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
            if not server:
                ctx.check_hostname = False  # Pin the rank's exact certificate below.
            ctx.verify_mode = ssl.CERT_REQUIRED
            ctx.load_cert_chain(self.cert, self.key)
            ctx.load_verify_locations(cadata="".join(e["cert"] for e in endpoints))
            return ctx

        server = context(True)
        client = context(False)

        def wrap(ctx, raw, inbound):
            try:
                raw.settimeout(self.timeout)
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                channel = ctx.wrap_socket(raw, server_side=inbound)
            finally:
                raw.close()
            return channel

        def close_output(stream):
            try:
                stream.close()
            except OSError:
                if not self.aborted:
                    raise

        def accept_inputs():
            # Accept and connect concurrently. Each TLS connection has one
            # direction, so no SSL object is used concurrently by two threads.
            with ExitStack() as pending:
                while len(self.inputs) < self.size - 1:
                    raw, _ = self.listener.accept()
                    channel = pending.enter_context(wrap(server, raw, True))
                    src = certs.index(channel.getpeercert(binary_form=True))
                    if src == self.rank or src in self.inputs:
                        raise ValueError("duplicate shuffle sender")
                    self.sockets.append(channel)
                    self.inputs[src] = pending.enter_context(channel.makefile("rb"))
                return pending.pop_all()

        with ExitStack() as outbound:
            with ThreadPoolExecutor(1) as pool:
                accepted = pool.submit(accept_inputs)
                inbound = None
                try:
                    for dest, endpoint in enumerate(endpoints):
                        if dest == self.rank:
                            continue
                        raw = socket.create_connection((endpoint["host"], endpoint["port"]), self.timeout)
                        channel = outbound.enter_context(wrap(client, raw, False))
                        if channel.getpeercert(binary_form=True) != certs[dest]:
                            raise ValueError("incorrect shuffle receiver")
                        self.sockets.append(channel)
                        self.outputs[dest] = channel.makefile("wb")
                        outbound.callback(close_output, self.outputs[dest])
                    inbound = accepted.result()
                except BaseException:
                    self.aborted = True
                    try:
                        self.listener.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    self.listener.close()
                    if inbound is not None:
                        inbound.close()
                    else:
                        try:
                            accepted.result().close()
                        except Exception:
                            pass
                    self.inputs.clear()
                    self.outputs.clear()
                    self.sockets.clear()
                    raise
                finally:
                    self.listener.close()
            self.enter_context(outbound.pop_all())
            self.enter_context(inbound)

    def partition(self, query, attempt, rows, *, route=None, sink=None, one_per_source=False, binary=False):
        """Route (row, encoded size) pairs; drain peers while producing batches."""
        group_blocks = route == "group-blocks"
        if group_blocks and (not binary or not self.group_shuffle):
            raise ValueError("group shuffle requires native block support")
        if binary and (not self.binary_gather or route not in ("gather", "group-blocks") or sink is None):
            raise ValueError("invalid binary Gather")
        read = block_frames.receive_blocks if binary else receive
        write = block_frames.send_blocks if binary else send_rows
        end = block_frames.send_end if binary else send
        keys = PLANS[query].keys if route is None else 1
        tag = dict(query=query, attempt=attempt)
        buckets = [[] for _ in range(self.size)]
        pending = {dest: [] for dest in self.outputs}
        pending_sizes = [0] * self.size
        counts = [0] * self.size
        budget = MAX_EXCHANGE
        lock = Lock()

        def charge(size):
            nonlocal budget
            with lock:
                budget -= size
                if budget < 0:
                    raise ValueError("shuffle exceeds worker budget")

        received_bytes = [0] * self.size
        received_counts = [0] * self.size
        sent_bytes = 0

        def abort():
            self.aborted = True
            for channel in self.sockets:
                try:
                    channel.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        def drain(src):
            while True:
                frame, size = read(self.inputs[src])
                received_bytes[src] += size
                if frame.get("attempt") != attempt or frame.get("query") != query:
                    raise ValueError("unexpected shuffle attempt")
                if "end" in frame:
                    if frame["end"] != received_counts[src]:
                        raise ValueError("incomplete shuffle stream")
                    return
                batch = frame["rows"]
                if group_blocks and any(struct.unpack_from("<I", block)[0] != self.rank for block in batch):
                    raise ValueError("misrouted group block")
                if route == "local" or (route == "gather" and self.rank != 0) or (route not in ("broadcast","gather","group-blocks") and
                        any(owner(row[:keys], self.size) != self.rank for row in batch)):
                    raise ValueError("incorrect shuffle partition")
                received_counts[src] += len(batch)
                if sink is None:
                    charge(size)
                    buckets[src].extend(batch)
                else:
                    sink(batch)

        def read_peer(src):
            try:
                drain(src)
            except Exception:
                abort()
                raise

        with ThreadPoolExecutor(max(1, len(self.inputs))) as pool:
            readers = [pool.submit(read_peer, src) for src in self.inputs]
            try:
                local_batch = []
                local_size = 0
                for row, size in rows:
                    if group_blocks:
                        dest, = struct.unpack_from("<I", row)
                        if dest >= self.size:
                            raise ValueError("invalid group owner")
                        destinations = (dest,)
                    elif route == "broadcast":
                        destinations = range(self.size)
                    elif route == "gather":
                        destinations = (0,)
                    elif route == "local":
                        destinations = (self.rank,)
                    else:
                        destinations = (owner(row[:keys], self.size),)
                    for dest in destinations:
                        counts[dest] += 1
                        if dest == self.rank:
                            if sink is None:
                                charge(size)
                                buckets[self.rank].append(row)
                            else:
                                local_batch.append(row)
                                local_size += size
                                if len(local_batch) == 128 or local_size >= 256 << 10:
                                    sink(local_batch)
                                    local_batch.clear()
                                    local_size = 0
                            received_counts[self.rank] += 1
                        else:
                            batch = pending[dest]
                            batch.append(row)
                            if sink is not None:
                                pending_sizes[dest] += size
                            if len(batch) == 128 or pending_sizes[dest] >= 256 << 10:
                                sent_bytes += write(self.outputs[dest], tag, batch)
                                batch.clear()
                                pending_sizes[dest] = 0
                if local_batch:
                    sink(local_batch)
                for dest, stream in self.outputs.items():
                    if pending[dest]:
                        sent_bytes += write(stream, tag, pending[dest])
                    sent_bytes += end(stream, dict(**tag, end=counts[dest]))
                draining = monotonic()
                for reader in readers:
                    reader.result()
                drain_seconds = monotonic() - draining
            except OSError:
                abort()
                # A rejected peer frame can break our concurrent End write.
                # Report that validation failure to the coordinator.
                for reader in readers:
                    error = reader.exception()
                    if isinstance(error, ValueError):
                        raise error
                raise
            except BaseException:
                abort()
                raise
        if one_per_source:
            expected = int(route == "broadcast" or (route == "gather" and self.rank == 0))
            if any(count != expected for count in received_counts):
                abort()
                raise ValueError("expected one contribution from each assigned rank")
        incoming = [row for bucket in buckets for row in bucket]
        return incoming, dict(drain_seconds=drain_seconds, mapped=sum(counts), cross=sum(counts)-counts[self.rank],
                              local=counts[self.rank], received=sum(received_counts),
                              peer_bytes_sent=sent_bytes, peer_bytes_received=sum(received_bytes))
