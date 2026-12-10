"""Loopback framing, connection ownership and bounded writer scheduling."""
from collections import deque
from dataclasses import dataclass, field
import json
import os
import signal
import socket
import struct
import threading
import time

from .store import Engine, Unknown
from .tree import Error

FRAME_LIMIT = 65536
LENGTH = struct.Struct('!I')


def reject_constant(value):
    raise ValueError(f'invalid JSON constant: {value}')


def receive(sock, idle=120):
    sock.settimeout(idle)
    first = sock.recv(1)
    if not first:
        return None
    deadline = time.monotonic()+5

    def take(size):
        out = bytearray(size)
        view = memoryview(out)
        while view:
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise TimeoutError('frame timeout')
            sock.settimeout(remaining)
            count = sock.recv_into(view)
            if not count:
                raise EOFError('truncated_frame')
            view = view[count:]
        return out

    length, = LENGTH.unpack(first+take(3))
    if not 1 <= length <= FRAME_LIMIT:
        raise EOFError('frame_size')
    try:
        body = json.loads(take(length).decode('utf-8'), parse_constant=reject_constant)
    except (ValueError, RecursionError) as exc:
        raise Error('invalid_json') from exc
    if type(body) is not dict:
        raise Error('invalid_message')
    return body


def send(sock, message):
    data = json.dumps(message, ensure_ascii=True, allow_nan=False, separators=(',', ':')).encode('ascii')
    if len(data) > FRAME_LIMIT:
        raise Error('frame_size')
    sock.settimeout(5)
    sock.sendall(LENGTH.pack(len(data))+data)


def error(code):
    return dict(ok=False, error=str(code))


@dataclass
class Job:
    request: dict
    queued_until: float
    response_until: float
    started: bool = False
    result: dict | None = None
    done: threading.Event = field(default_factory=threading.Event)


class Writer(threading.Thread):
    def __init__(self, engine, guard):
        super().__init__(daemon=True)
        self.engine = engine
        self.guard = guard
        self.condition = threading.Condition()
        self.queue = deque()
        self.active = False
        self.compact = None
        self.stopping = False

    def submit(self, request):
        now = time.monotonic()
        if request['op'] == 'compact':
            with self.condition:
                if self.stopping:
                    return error('unavailable')
                if self.compact is not None:
                    # A compaction is already in flight; never cancel it.
                    return error('busy')
                job = Job(request, now+5, now+15)
                self.compact = job
                thread = threading.Thread(target=self._run_compact, args=(job,),
                                          name='compact', daemon=True)
                thread.start()
            if not job.done.wait(max(0, job.response_until-time.monotonic())):
                return error('result_unknown')
            return job.result
        job = Job(request, now+5, now+15)
        with self.condition:
            # A scheduled job plus a backup are permitted even before the worker wakes.
            if self.stopping:
                return error('unavailable')
            if len(self.queue)+self.active >= 2:
                return error('busy')
            self.queue.append(job)
            self.condition.notify()
            while not job.started and not job.done.is_set():
                remaining = job.queued_until-time.monotonic()
                if remaining <= 0:
                    self.queue.remove(job)
                    return error('queue_timeout')
                self.condition.wait(remaining)
        if not job.done.wait(max(0, job.response_until-time.monotonic())):
            return error('result_unknown')
        return job.result

    def stop(self):
        with self.condition:
            self.stopping = True
            while self.queue:
                job = self.queue.popleft()
                job.result = error('unavailable')
                job.done.set()
            compact = self.compact
            self.condition.notify_all()
        if compact is not None:
            # Let an in-flight durable publication finish before the engine closes.
            compact.done.wait(9)
            return compact.done.is_set()
        return True

    def _run_compact(self, job):
        try:
            self.guard.set(('compact',), max(.1, job.response_until-time.monotonic()+1))
            out = self.engine.compact(deadline=job.response_until)
            job.result = dict(ok=True, **out)
        except Error as exc:
            job.result = error(exc)
        except Exception:
            with self.engine.state:
                self.engine.failed = True
            job.result = error('result_unknown')
        finally:
            self.guard.clear(('compact',))
            with self.condition:
                self.compact = None
                job.done.set()
                self.condition.notify_all()

    def run(self):
        while True:
            with self.condition:
                if not self.queue and not self.stopping:
                    self.condition.wait(.1)
                if self.stopping:
                    return
                job = self.queue.popleft() if self.queue else None
                if job:
                    if time.monotonic() >= job.queued_until:
                        job.result = error('queue_timeout')
                        job.done.set()
                        self.condition.notify_all()
                        continue
                    self.active = job.started = True
                    self.condition.notify_all()
            if job is None:
                try:
                    self.guard.set(self, 15)
                    self.engine.maintain()
                except Unknown:
                    return
                finally:
                    self.guard.clear(self)
                continue
            try:
                self.guard.set(self, max(.1, job.response_until-time.monotonic()+1))
                req = job.request
                out = self.engine.apply(req.get('expected'), req.get('changes'),
                                        deadline=job.response_until)
                job.result = dict(ok=True, **out)
            except Error as exc:
                job.result = error(exc)
            except Exception:
                with self.engine.state:
                    self.engine.failed = True
                job.result = error('result_unknown')
            finally:
                self.guard.clear(self)
                with self.condition:
                    self.active = False
                    job.done.set()
                    self.condition.notify_all()


class Supervision(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.deadlines = {'startup': time.monotonic()+45}
        self.lock = threading.Lock()
        self.shutdown_at = float('inf')
        self.finished = threading.Event()

    def set(self, key, seconds):
        with self.lock:
            self.deadlines[key] = time.monotonic()+seconds

    def clear(self, key):
        with self.lock:
            self.deadlines.pop(key, None)

    def run(self):
        while not self.finished.wait(.05):
            with self.lock:
                if min(self.shutdown_at, *self.deadlines.values(), float('inf')) <= time.monotonic():
                    os._exit(124)


def loopback(port):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind(('127.0.0.1', port))
    except BaseException:
        listener.close()
        raise
    return listener, listener.getsockname()[1]


def serve(directory, port, *, engine_options=None):
    guard = Supervision()
    guard.start()
    stopping = threading.Event()

    def stop(*unused):
        guard.shutdown_at = min(guard.shutdown_at, time.monotonic()+9.8)
        stopping.set()

    old_signals = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    peers = {}
    peer_lock = threading.Lock()
    engine = writer = None

    def connection(sock):
        owner = object()
        try:
            with sock:
                while not stopping.is_set():
                    try:
                        req = receive(sock)
                    except Error as exc:
                        send(sock, error(exc))
                        continue
                    if req is None:
                        return
                    try:
                        op = req.get('op')
                        if op in ('apply', 'compact'):
                            answer = writer.submit(req)
                        else:
                            deadline = time.monotonic()+5
                            # Cooperative query deadline plus an escape for stalled system calls.
                            guard.set(owner, 5.5)
                            try:
                                if op == 'pin':
                                    out = engine.pin(owner)
                                elif op == 'release':
                                    out = engine.release(owner, req.get('handle'))
                                elif op == 'status':
                                    out = engine.status()
                                elif op in ('rank', 'select', 'neighbors', 'scan'):
                                    out = engine.read(owner, op, req, deadline=deadline)
                                else:
                                    raise Error('invalid_operation')
                                if time.monotonic() >= deadline:
                                    raise Error('timeout')
                                answer = dict(ok=True, **out)
                            finally:
                                guard.clear(owner)
                    except Error as exc:
                        answer = error(exc)
                    except OSError:
                        answer = error('read_error')
                    send(sock, answer)
        except (OSError, EOFError, Error):
            pass
        finally:
            engine.disconnect(owner)
            with peer_lock:
                peers.pop(sock, None)

    try:
        engine = Engine(directory, **(engine_options or {}))
        listener, bound_port = loopback(port)
        with listener:
            listener.listen(8)
            listener.settimeout(.1)
            writer = Writer(engine, guard)
            writer.start()
            print(json.dumps(dict(ready=True, port=bound_port, pid=os.getpid())), flush=True)
            guard.clear('startup')
            while not stopping.is_set() and not engine.failed:
                try:
                    sock, _ = listener.accept()
                except TimeoutError:
                    continue
                with peer_lock:
                    if len(peers) < 8:
                        thread = threading.Thread(target=connection, args=(sock,), daemon=True)
                        peers[sock] = thread
                        thread.start()
                        continue
                with sock:
                    # A refusal fits in a single small send and cannot stall accept.
                    sock.setblocking(False)
                    try:
                        data = b'{"ok":false,"error":"busy"}'
                        sock.send(LENGTH.pack(len(data))+data)
                    except OSError:
                        pass
            return 1 if engine.failed else 0
    finally:
        guard.set('shutdown', 9.8)
        stopping.set()
        compact_finished = True
        if writer:
            compact_finished = writer.stop()
        with peer_lock:
            closing = list(peers.items())
        for sock, _ in closing:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for _, thread in closing:
            thread.join()
        if writer:
            writer.join()
        if engine and compact_finished:
            engine.close()
        for sig, handler in old_signals.items():
            signal.signal(sig, handler)
        guard.finished.set()
        guard.join()
