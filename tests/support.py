"""Black-box process controls and an independent frequency-table oracle."""
import contextlib
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import subprocess
import sys
import time

from ranked_multiset_pages.service import receive, send

ROOT = Path(__file__).resolve().parents[1]
PYTHON = sys.executable or (os.readlink('/proc/self/exe') if sys.platform == 'linux' else 'python3')

# Formal measurement cage: 2 CPUs, 2048 MiB, 128 PIDs (the cgroup quota when
# available; the rlimit/affinity equivalent otherwise).
CAGE = dict(cpus=2, memory_bytes=2048 << 20, pids=128)


def cage_preexec(cage=CAGE):
    """Best-effort unprivileged equivalent of the cgroup CPU quota.

    CPU affinity pins the service to two cores. Memory and PID cannot be fenced
    without a delegated cgroup (RLIMIT_AS counts mapped address space and breaks
    threaded Python; RLIMIT_NPROC is per-UID, not per-process), so callers verify
    the measured RSS against the memory budget and rely on the protocol's own
    8-connection / 2-writer bounds for process count.
    """
    def limit():
        try:
            os.sched_setaffinity(0, set(range(cage['cpus'])))
        except OSError:
            pass
    return limit


def dump(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def wait_until(predicate, timeout=8):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.005)
    raise AssertionError('deadline waiting for condition')


def connect(endpoint):
    return socket.create_connection(('127.0.0.1', int(endpoint)), timeout=5)


class Peer:
    def __init__(self, port):
        self.sock = connect(port)

    def raw(self, op, **params):
        send(self.sock, dict(op=op, **params))
        response = receive(self.sock, 17)
        assert response is not None, op
        return response

    def call(self, op, **params):
        answer = self.raw(op, **params)
        assert answer.pop('ok'), (op, params, answer)
        return answer

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.sock.close()


class Service:
    def __init__(self, home, data, phase=None, *, storage_only=False, preexec_fn=None):
        self.home = Path(home)
        self.home.mkdir()
        self.out = self.home/'stdout'
        self.err = self.home/'stderr'
        self.storage_only = storage_only
        args = [PYTHON, '-B', '-m']
        if storage_only or phase:
            args += ['tests.fixture', str(data), str(self.home), phase or 'none',
                     'storage' if storage_only else 'tcp']
        else:
            args += ['ranked_multiset_pages', 'serve', '--dir', str(data), '--port', '0']
        self.args = args
        with self.out.open('wb') as out, self.err.open('wb') as err:
            self.proc = subprocess.Popen(args, cwd=ROOT, stdout=out, stderr=err,
                                         preexec_fn=preexec_fn)
        self.rss = None
        self.status = None

    def ready(self):
        def port():
            text = self.out.read_text()
            if '\n' not in text:
                if self.poll():
                    raise AssertionError(f'service exited before readiness: {self.err.read_text()}')
                return None
            ready = json.loads(text.splitlines()[0])
            assert ready['ready'] and ready['pid'] == self.proc.pid
            return 'file:'+str(self.home/'requests') if self.storage_only else ready['port']
        return wait_until(port, 46)

    def _finish(self, pid, status, usage):
        assert pid == self.proc.pid
        self.status = self.proc.returncode = os.waitstatus_to_exitcode(status)
        self.rss = usage.ru_maxrss/(1024 if sys.platform == 'darwin' else 1)

    def poll(self):
        if self.status is None:
            pid, status, usage = os.wait4(self.proc.pid, os.WNOHANG)
            if pid:
                self._finish(pid, status, usage)
        return self.status is not None

    def reap(self, sig=None, timeout=10):
        if self.poll():
            return self.status
        if sig:
            os.kill(self.proc.pid, sig)
        deadline = time.monotonic()+timeout
        while not self.poll():
            if time.monotonic() >= deadline:
                os.kill(self.proc.pid, signal.SIGKILL)
                self._finish(*os.wait4(self.proc.pid, 0))
                raise AssertionError('service exit deadline exceeded')
            time.sleep(.005)
        return self.status

    def logs(self):
        print(f'service pid={self.proc.pid} exit={self.status} {shlex.join(self.args)}', flush=True)
        for name, path in (('stdout', self.out), ('stderr', self.err)):
            print(f'[{name}]', flush=True)
            print(path.read_text(errors='replace'), end='', flush=True)


@contextlib.contextmanager
def service(home, data, phase=None, *, storage_only=False, preexec_fn=None):
    process = Service(home, data, phase, storage_only=storage_only,
                      preexec_fn=preexec_fn)
    try:
        yield process
    finally:
        try:
            if process.status is None:
                process.reap(signal.SIGTERM)
        finally:
            process.logs()


def update(table, changes):
    for key, delta in changes:
        count = table.get(key, 0)+delta
        assert count >= 0
        if count:
            table[key] = count
        else:
            table.pop(key, None)


def oracle(table, op, params):
    rows = sorted([[key, count] for key, count in table.items()])
    if op == 'rank':
        return {'rank': sum(count for key, count in rows if key < params['x'])}
    if op == 'select':
        index, first = params['i'], 0
        for key, count in rows:
            if first <= index < first+count:
                return dict(key=key, count=count, first=first)
            first += count
        raise AssertionError('oracle index out of range')
    if op == 'neighbors':
        left = [row for row in rows if row[0] < params['x']]
        right = [row for row in rows if row[0] > params['x']]
        return dict(predecessor=left[-1] if left else None, successor=right[0] if right else None)
    rows = [row for row in rows if params.get('lo', -(1<<63)) <= row[0] <= params.get('hi', (1<<63)-1)
            and row[0] > params.get('after', -(1<<63)-1)]
    limit = params.get('limit', 128)
    return dict(items=rows[:limit], has_more=len(rows) > limit,
                after=rows[min(len(rows), limit)-1][0] if rows else None)


def compare(answer, table, version, op, params):
    answer = answer.copy()
    assert answer.pop('version') == version
    for metric in ('page_reads', 'cache_hits'):
        assert type(answer[metric]) is int and answer.pop(metric) >= 0
    assert answer == oracle(table, op, params), (answer, op, params)
