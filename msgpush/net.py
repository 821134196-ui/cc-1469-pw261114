"""A real TCP wrapper around the gateway, for an end-to-end demonstration.

Wire: on accept the server writes a 4-byte big-endian stream id (connection
preamble), then only framed DATA/ACK/CONTROL frames flow.  Each connection owns
one gateway stream.  Server publishing is thread-safe: ``publish`` hands the
payload to the owning session thread and waits for the outcome (message id or
``Backpressure``).
"""

from __future__ import annotations

import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from queue import Empty, Queue

from . import protocol
from .engine import Backpressure, Config, Gateway, StreamClosed, UnknownStream


@dataclass
class _Job:
    stream_id: int
    payload: bytes
    note: str
    done: threading.Event = field(default_factory=threading.Event)
    message_id: int | None = None
    error: BaseException | None = None


class _Session(threading.Thread):
    """Owns one client socket and one gateway stream."""

    def __init__(self, server: "PushServer", conn: socket.socket, stream_id: int) -> None:
        super().__init__(daemon=True, name=f"session-{stream_id}")
        self.server = server
        self.conn = conn
        self.stream_id = stream_id
        self.decoder = protocol.FrameDecoder()
        self.tick = 0
        self.running = True

    def run(self) -> None:
        try:
            self.conn.sendall(struct.pack(">I", self.stream_id))
            self.conn.settimeout(0.05)
            while self.running:
                self._read_available()
                self._drain_jobs()
                if not self._pump():
                    self._read_available()
                    self._pump()
                self.tick += 1
                time.sleep(0.005)
        except (ConnectionError, OSError):
            pass
        finally:
            self.server._session_closed(self.stream_id)
            try:
                self.conn.close()
            except OSError:
                pass

    def _read_available(self) -> None:
        while True:
            try:
                data = self.conn.recv(65536)
            except socket.timeout:
                return
            except (ConnectionError, OSError):
                self.running = False
                return
            if not data:
                self.running = False
                return
            for frame in self.decoder.feed(data):
                with self.server.lock:
                    if frame.type == protocol.ACK:
                        try:
                            self.server.gw.ack(
                                self.stream_id, frame.message_id, frame.seq, tick=self.tick
                            )
                        except Exception:  # stale ack for a completed message
                            pass
                    elif frame.type == protocol.CONTROL:
                        try:
                            self.server.gw.apply_control(self.stream_id, frame.seq, tick=self.tick)
                        except StreamClosed:
                            self.running = False
                            return
                    else:  # clients never send DATA
                        self.running = False
                        return

    def _drain_jobs(self) -> None:
        while True:
            try:
                job = self.server.jobs.get_nowait()
            except Empty:
                return
            if job.stream_id != self.stream_id:
                self.server.jobs.put(job)  # not ours; put it back
                return
            with self.server.lock:
                try:
                    if self.server.gw.streams[self.stream_id].closed:
                        raise StreamClosed(f"stream {self.stream_id} is closed")
                    job.message_id = self.server.gw.publish(
                        self.stream_id, job.payload, tick=self.tick, note=job.note
                    )
                except BaseException as exc:  # hand back to the publisher thread
                    job.error = exc
                finally:
                    job.done.set()

    def _pump(self) -> bool:
        with self.server.lock:
            if self.server.gw.streams[self.stream_id].closed:
                self.running = False
                return False
            frames = self.server.gw.send(
                self.stream_id, tick=self.tick, budget=self.server.send_budget
            )
        if frames:
            try:
                self.conn.sendall(b"".join(frames))
            except (ConnectionError, OSError):
                self.running = False
                return False
        return True


class PushServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        config: Config | None = None,
        mode: str = "rr",
        send_budget: int = 8,
    ) -> None:
        self.gw = Gateway(config or Config(), collect_events=False)
        self.mode = mode
        self.send_budget = send_budget
        self.lock = threading.Lock()
        self.jobs: Queue[_Job] = Queue()
        self.sessions: dict[int, _Session] = {}
        self._next_stream = 1
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((host, port))
        self._sock.listen(8)
        self._sock.settimeout(0.1)
        self.host, self.port = self._sock.getsockname()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._running = True
        self._lock_sessions = threading.Lock()

    def start(self) -> "PushServer":
        self._accept_thread.start()
        return self

    def _accept_loop(self) -> None:
        while self._running:
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock_sessions:
                sid = self._next_stream
                self._next_stream += 1
                with self.lock:
                    self.gw.open_stream(sid, mode=self.mode)
                session = _Session(self, conn, sid)
                self.sessions[sid] = session
            session.start()

    def _session_closed(self, stream_id: int) -> None:
        with self._lock_sessions:
            self.sessions.pop(stream_id, None)

    def publish(self, stream_id: int, payload: bytes, note: str = "", timeout: float = 2.0) -> int:
        job = _Job(stream_id, payload, note)
        self.jobs.put(job)
        if not job.done.wait(timeout):
            raise TimeoutError("publish was not applied in time")
        if job.error is not None:
            raise job.error
        if job.message_id is None:  # transient timeout; retry once
            return self.publish(stream_id, payload, note=note, timeout=timeout)
        return job.message_id

    def stats(self) -> dict:
        with self.lock:
            return self.gw.stats()

    def close(self) -> None:
        self._running = False
        try:
            self._sock.close()
        except OSError:
            pass
        with self._lock_sessions:
            sessions = list(self.sessions.values())
        for session in sessions:
            session.running = False
            try:
                session.conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def __enter__(self) -> "PushServer":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.close()


class NetClient:
    """Minimal blocking client: read preamble, decode frames, ack, send controls."""

    def __init__(self, conn: socket.socket, stream_id: int) -> None:
        self.conn = conn
        self.stream_id = stream_id
        self.conn.settimeout(0.05)
        self.decoder = protocol.FrameDecoder()
        self.partials: dict[int, dict[int, bytes]] = {}
        self.payloads: dict[int, bytes] = {}
        self.completed: list[int] = []
        self.received_segments = 0
        self.ack_delay = 0.0
        self.closed = False

    @classmethod
    def connect(
        cls, host: str, port: int, *, ack_delay: float = 0.0, timeout: float = 2.0
    ) -> "NetClient":
        deadline = time.monotonic() + timeout
        last: OSError | None = None
        while time.monotonic() < deadline:
            try:
                conn = socket.create_connection((host, port), timeout=0.5)
                break
            except OSError as exc:
                last = exc
                time.sleep(0.01)
        else:
            raise TimeoutError(f"could not connect to {host}:{port}") from last
        conn.settimeout(0.5)
        preamble = _recv_exact(conn, 4)
        client = cls(conn, struct.unpack(">I", preamble)[0])
        client.ack_delay = ack_delay
        return client

    def pump(self, seconds: float = 0.5) -> None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                data = self.conn.recv(65536)
            except socket.timeout:
                continue
            except (ConnectionError, OSError):
                self.closed = True
                return
            if not data:
                self.closed = True
                return
            for frame in self.decoder.feed(data):
                if frame.type != protocol.DATA:
                    continue
                self.received_segments += 1
                chunk = self.partials.setdefault(frame.message_id, {})
                chunk[frame.seq] = frame.payload
                self.conn.sendall(protocol.encode_ack(self.stream_id, frame.message_id, frame.seq + 1))
                if self.ack_delay:
                    time.sleep(self.ack_delay)
                if len(chunk) == frame.total:
                    self.payloads[frame.message_id] = b"".join(
                        chunk[i] for i in range(frame.total)
                    )
                    self.completed.append(frame.message_id)
                    del self.partials[frame.message_id]

    def wait_for(self, predicate, timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate(self):
                return True
            self.pump(0.05)
        return predicate(self)

    def pause(self) -> None:
        self.conn.sendall(protocol.encode_control(self.stream_id, protocol.CTRL_PAUSE))

    def resume(self) -> None:
        self.conn.sendall(protocol.encode_control(self.stream_id, protocol.CTRL_RESUME))

    def close(self) -> None:
        if self.closed:
            return
        try:
            self.conn.sendall(protocol.encode_control(self.stream_id, protocol.CTRL_CLOSE))
            self.conn.shutdown(socket.SHUT_WR)
        except OSError:
            pass  # already torn down; close is idempotent
        finally:
            self.closed = True
            try:
                self.conn.close()
            except OSError:
                pass


def _recv_exact(conn: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("connection closed during preamble")
        buf += chunk
    return buf
