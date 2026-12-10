"""Seed-20831 undo acceptance scenario shared by the CLI verifier and tests.

The sequence mirrors the task specification verbatim:

* the repository mixed workload seed 20831 preloads 2,050 keys to version 65
  in the original order (65 batches of 32/2);
* the original three-client split (writer / long-lived old reader / fresh
  reader) executes the first four waves: 16 ordinary batches and 32 queries;
* wave four performs the generation compaction, then the directory is
  reopened by a real service process;
* a reader holds version 81 while the maintainer rejects undo to 72
  (nine commits back) and accepts undo to 73 (exactly the last eight);
* full paginated scans and boundary ordinals of versions 81 and 82 are
  checked against independent multiplicity tables;
* after releasing the old view, the smallest int64 key gains one (v83), the
  tree is compacted and the directory is restarted; the increment survives
  and undo 83 -> 82 is available;
* a polling meter records the directory logical-byte peak against 4 MiB;
* separate directories exercise SIGKILL at the two undo publication points.
"""
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.support import (  # noqa: E402
    PYTHON, Peer, Service, compare, update, wait_until,
)
from tests.workload import ROLES, plan, publish  # noqa: E402
from ranked_multiset_pages.tree import LOW  # noqa: E402

SEED = 20831
WAVE_COUNT = 4
BYTE_LIMIT = 4 * 1024 * 1024  # 4,194,304 logical directory bytes
QUERY_DEADLINE_NS = 5_000_000_000
CHANGE_DEADLINE_NS = 15_000_000_000
NEW_KEY = 777_777  # outside every workload key range; used by kill branches


def make_spec():
    spec = plan()
    spec['waves'] = spec['waves'][:WAVE_COUNT]
    return spec


def oracle_tables(spec):
    """Independent multiplicity tables at every version used by the scenario."""
    v65 = dict(spec['initial'])
    version = 65
    v73 = dict(v65)
    for wave in spec['waves'][:2]:
        for rows in wave['batches']:
            update(v73, rows)
            version += 1
    assert version == 73
    v81 = dict(v73)
    for wave in spec['waves'][2:]:
        for rows in wave['batches']:
            update(v81, rows)
            version += 1
    assert version == 81
    v82 = dict(v73)  # undo 81 -> 73 restores exactly the v73 content
    v83 = dict(v73)
    update(v83, [[LOW, 1]])
    return {'v65': v65, 'v73': v73, 'v81': v81, 'v82': v82, 'v83': v83}


def changed_keys(table_a, table_b):
    return sum(1 for key in set(table_a) | set(table_b)
               if table_a.get(key, 0) != table_b.get(key, 0))


class DirMeter:
    """Poll the sum of logical file lengths in one directory."""

    def __init__(self, directory, interval=0.001):
        self.path = Path(directory)
        self.interval = interval
        self.peak = 0
        self.samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name='dir-meter', daemon=True)

    def _sum(self):
        total = 0
        with os.scandir(self.path) as listing:
            for entry in listing:
                try:
                    total += entry.stat(follow_symlinks=False).st_size
                except FileNotFoundError:
                    pass
        return total

    def _run(self):
        while not self._stop.is_set():
            try:
                value = self._sum()
                self.peak = max(self.peak, value)
                self.samples += 1
            except FileNotFoundError:
                pass
            self._stop.wait(self.interval)

    def start(self):
        self.peak = self._sum()
        self._thread.start()
        return self

    def sample(self):
        self.peak = max(self.peak, self._sum())
        return self.peak

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sample()
        return self.peak


def timed_call(peer, op, *args, **params):
    started = time.monotonic_ns()
    answer = peer.call(op, *args, **params)
    return answer, time.monotonic_ns() - started


def scan_all(peer, handle):
    """Page through a whole view with the protocol cursor; return sorted rows."""
    rows = []
    after = None
    max_ns = 0
    pages = 0
    while True:
        params = {'handle': handle, 'limit': 128}
        if after is not None:
            params['after'] = after
        started = time.monotonic_ns()
        out = peer.call('scan', **params)
        max_ns = max(max_ns, time.monotonic_ns() - started)
        pages += 1
        rows.extend((key, count) for key, count in out['items'])
        if not out['has_more']:
            break
        after = out['after']
        assert after is not None
    return sorted(rows), pages, max_ns


def boundary_all(peer, handle, table, version):
    """Assert rank at every key and select at both boundary ordinals."""
    rows = sorted(table.items())
    first = 0
    max_ns = 0
    calls = 0
    for key, count in rows:
        started = time.monotonic_ns()
        rank = peer.call('rank', handle=handle, x=key)
        max_ns = max(max_ns, time.monotonic_ns() - started)
        calls += 1
        assert rank['version'] == version and rank['rank'] == first, (key, rank, first)

        started = time.monotonic_ns()
        left = peer.call('select', handle=handle, i=first)
        max_ns = max(max_ns, time.monotonic_ns() - started)
        calls += 1
        assert (left['version'], left['key'], left['count'], left['first']) == (
            version, key, count, first), (key, left)

        started = time.monotonic_ns()
        right = peer.call('select', handle=handle, i=first + count - 1)
        max_ns = max(max_ns, time.monotonic_ns() - started)
        calls += 1
        assert (right['version'], right['key'], right['count'], right['first']) == (
            version, key, count, first), (key, right)
        first += count
    assert first == sum(table.values())
    return dict(keys=len(rows), calls=calls, max_ns=max_ns)


def verify_four_waves(home, spec):
    """Same oracle checks as tests.workload.verify but for the four-wave spec."""
    old = dict(spec['initial'])
    current = old.copy()
    initial_version = math.ceil(len(old) / 32)
    version, generation = initial_version, 1
    samples = []
    for index, wave in enumerate(spec['waves']):
        writer = json.loads((home / f'writer-{index}').read_text())['results']
        assert len(writer) == len(wave['batches']) + int(wave['compact'])
        for changes, result in zip(wave['batches'], writer):
            update(current, changes)
            version += 1
            assert result == dict(version=version, total=sum(current.values())), (
                index, result, version)
        if wave['compact']:
            generation += 1
            assert writer[-1] == dict(version=version, generation=generation)
        for role, table, expected_version in (('old', old, initial_version),
                                              ('fresh', current, version)):
            out = json.loads((home / f'{role}-{index}').read_text())
            assert (out['pinned']['version'], out['pinned']['total']) == (
                expected_version, sum(table.values()))
            assert len(out['results']) == len(wave['queries'][role])
            for (op, params), entry in zip(wave['queries'][role], out['results']):
                compare(entry['result'], table, expected_version, op, params)
                assert entry['ns'] > 0
                assert entry['ns'] < QUERY_DEADLINE_NS, (role, index, op, entry['ns'])
                samples.append(dict(wave=index + 1, reader=role, operation=op,
                                    latency_ns=entry['ns'],
                                    page_reads=entry['result']['page_reads'],
                                    cache_hits=entry['result']['cache_hits']))
    assert len(samples) == WAVE_COUNT * 2 * 4
    return samples


def run_three_clients(home, port, spec, *, wave_timeout=90):
    """Launch the original writer/old/fresh worker processes and drive barriers."""
    home.mkdir(parents=True, exist_ok=True)
    publish(home / 'plan.json', spec)
    clients = []
    for role in ROLES:
        args = [PYTHON, '-B', '-m', 'tests.workload', str(home), role, str(port)]
        out = (home / f'{role}.stdout').open('wb')
        err = (home / f'{role}.stderr').open('wb')
        proc = subprocess.Popen(args, cwd=ROOT, stdout=out, stderr=err)
        clients.append((role, proc, out, err))
    try:
        wait_until(lambda: all((home / f'{role}-ready').exists() for role, _, _, _ in clients), 46)
        started = time.monotonic()
        for index in range(len(spec['waves'])):
            (home / f'go-{index}').touch()
            remaining = wave_timeout - (time.monotonic() - started)
            wait_until(
                lambda i=index: all((home / f'{role}-{i}').exists() for role, _, _, _ in clients),
                max(1.0, remaining))
        (home / 'finish').touch()
        for role, proc, out, err in clients:
            try:
                code = proc.wait(timeout=10)
            finally:
                out.close(); err.close()
            assert code == 0, (role, code, (home / f'{role}.stderr').read_text(errors='replace')[-4000:])
        return verify_four_waves(home, spec)
    finally:
        for role, proc, out, err in clients:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            try:
                out.close(); err.close()
            except Exception:
                pass


class PreparedV81:
    def __init__(self, home, data, spec, tables, server, port):
        self.home = Path(home)
        self.data = Path(data)
        self.spec = spec
        self.tables = tables
        self.server = server
        self.port = port


def prepare_v81(home, data, *, run2_phase=None):
    """Run the full four-wave mixed load + compaction + clean restart at v81."""
    home = Path(home)
    data = Path(data)
    home.mkdir(parents=True, exist_ok=True)
    spec = make_spec()
    tables = oracle_tables(spec)

    first = Service(home / 'service1', data)
    try:
        port1 = first.ready()
        with Peer(port1) as control:
            version = 0
            for start in range(0, len(spec['initial']), 32):
                result = control.call('apply', expected=version,
                                      changes=spec['initial'][start:start + 32])
                version += 1
                assert result['version'] == version
            assert control.call('status')['keys'] == 2050
            run_three_clients(home, port1, spec)
            wait_until(lambda: control.call('status')['pending_bytes'] == 0, 15)
        assert first.reap(signal.SIGTERM) == 0
    except BaseException:
        if first.status is None:
            first.reap(signal.SIGKILL)
        raise

    second_home = home / 'service2'
    second = Service(second_home, data, phase=run2_phase) if run2_phase else Service(second_home, data)
    port2 = second.ready()
    return PreparedV81(home, data, spec, tables, second, port2)


def _check_full_view(peer, handle, table, version, label, timings):
    rows, pages, scan_ns = scan_all(peer, handle)
    expected = sorted(table.items())
    assert rows == expected, (label, 'scan mismatch', len(rows), len(expected))
    boundary = boundary_all(peer, handle, table, version)
    timings['query_max_ns'] = max(timings['query_max_ns'], scan_ns, boundary['max_ns'])
    return dict(label=label, keys=len(table), scan_pages=pages,
                boundary_calls=boundary['calls'], scan_max_ns=scan_ns,
                boundary_max_ns=boundary['max_ns'])


def full_round(home, label):
    """One complete prescribed measurement round; raises on any violation."""
    home = Path(home)
    data = home / 'data'
    home.mkdir(parents=True, exist_ok=True)
    spec = make_spec()
    tables = oracle_tables(spec)
    changed = changed_keys(tables['v73'], tables['v81'])
    assert changed > 32, changed
    timings = dict(query_max_ns=0, change_max_ns=0, calls=0)
    checks = []

    server1 = Service(home / 'service', data)
    meter = None
    run2 = run3 = None
    try:
        port1 = server1.ready()
        with Peer(port1) as control:
            version = 0
            for start in range(0, len(spec['initial']), 32):
                started = time.monotonic_ns()
                result = control.call('apply', expected=version,
                                       changes=spec['initial'][start:start + 32])
                timings['change_max_ns'] = max(timings['change_max_ns'],
                                               time.monotonic_ns() - started)
                timings['calls'] += 1
                version += 1
                assert result['version'] == version
            assert version == 65
            assert control.call('status')['keys'] == 2050
            meter = DirMeter(data).start()  # window starts after preload
            samples = run_three_clients(home, port1, spec)
            timings['query_max_ns'] = max(timings['query_max_ns'],
                                          max(s['latency_ns'] for s in samples))
            wait_until(lambda: control.call('status')['pending_bytes'] == 0, 15)
        assert server1.reap(signal.SIGTERM) == 0
        checks.append(dict(name='four-wave three-client load and 32 oracle queries', passed=True,
                           samples=len(samples)))

        # Formal restart on the same directory: current logical version 81.
        run2 = Service(home / 'run2', data)
        port2 = run2.ready()
        reader = Peer(port2)
        maint = Peer(port2)
        checker = Peer(port2)
        readback = None
        try:
            pin81 = reader.call('pin')
            assert (pin81['version'], pin81['total']) == (81, sum(tables['v81'].values())), pin81
            h81 = pin81['handle']

            status = maint.call('status')
            assert (status['version'], status['undo_commits'], status['undo_oldest']) == (
                81, 8, 73), status

            rejected = maint.raw('undo', expected=81, target=72)
            assert rejected == {'ok': False, 'error': 'undo_expired'}, rejected
            status = maint.call('status')
            assert status['version'] == 81 and status['undo_commits'] == 8
            checks.append(dict(name='undo to 72 rejected (nine commits beyond window)', passed=True))

            started = time.monotonic_ns()
            undone = maint.call('undo', expected=81, target=73)
            timings['change_max_ns'] = max(timings['change_max_ns'],
                                           time.monotonic_ns() - started)
            timings['calls'] += 1
            assert undone == dict(version=82, total=sum(tables['v73'].values()), target=73,
                                  commits=8, changed=changed), undone
            status = maint.call('status')
            assert (status['version'], status['undo_commits'], status['undo_oldest']) == (
                82, 0, 82), status
            checks.append(dict(name='undo to 73 durable -> version 82', passed=True,
                               changed_keys=changed))

            comp_v81 = _check_full_view(reader, h81, tables['v81'], 81, 'version-81', timings)
            pin82 = checker.call('pin')
            assert pin82['version'] == 82
            h82 = pin82['handle']
            comp_v82 = _check_full_view(checker, h82, tables['v82'], 82, 'version-82', timings)
            checks.append(dict(name='full scans and boundary ordinals vs independent tables',
                               passed=True, v81=comp_v81, v82=comp_v82))

            # Re-reading the old fixed view still yields the original answers.
            rank_req = spec['waves'][3]['queries']['fresh'][0]
            select_req = spec['waves'][3]['queries']['fresh'][1]
            assert rank_req[0] == 'rank' and select_req[0] == 'select'
            compare(reader.call('rank', handle=h81, **rank_req[1]), tables['v81'], 81,
                    'rank', rank_req[1])
            compare(reader.call('select', handle=h81, **select_req[1]), tables['v81'], 81,
                    'select', select_req[1])

            again = maint.raw('undo', expected=82, target=73)
            assert again == {'ok': False, 'error': 'undo_expired'}, again
            assert maint.call('status')['version'] == 82
            checks.append(dict(name='undo 82 -> 73 rejected after reset', passed=True))

            reader.call('release', handle=h81)
            checker.call('release', handle=h82)
            reader.sock.close(); checker.sock.close()

            # Smallest signed int64 key gains one copy: version 83.
            started = time.monotonic_ns()
            wrote = maint.call('apply', expected=82, changes=[[LOW, 1]])
            timings['change_max_ns'] = max(timings['change_max_ns'],
                                           time.monotonic_ns() - started)
            timings['calls'] += 1
            assert wrote == dict(version=83, total=sum(tables['v83'].values())), wrote

            readback = Peer(port2)
            pin83 = readback.call('pin')
            assert pin83['version'] == 83 and pin83['total'] == sum(tables['v83'].values())
            h83 = pin83['handle']
            sel = readback.call('select', handle=h83, i=0)
            assert (sel['key'], sel['count'], sel['first']) == (LOW, tables['v83'][LOW], 0)
            rows, _, _ = scan_all(readback, h83)
            assert rows == sorted(tables['v83'].items())
            readback.call('release', handle=h83)
            readback.sock.close(); readback = None
            checks.append(dict(name='LOW int64 +1 persists into version 83', passed=True,
                               low_count=tables['v83'][LOW]))

            assert maint.call('status')['pinned'] == 0
            compacted = maint.call('compact')
            assert compacted['version'] == 83 and compacted['generation'] >= 3, compacted
            wait_until(lambda: maint.call('status')['pending_bytes'] == 0, 15)
            meter.sample()
        finally:
            for peer in (reader, maint, checker, readback):
                try:
                    peer and peer.sock.close()
                except Exception:
                    pass
            peak = meter.stop() if meter else 0
        assert peak <= BYTE_LIMIT, (label, peak, BYTE_LIMIT)
        assert timings['query_max_ns'] < QUERY_DEADLINE_NS, timings
        assert timings['change_max_ns'] < CHANGE_DEADLINE_NS, timings
        checks.append(dict(name='directory logical-byte peak within 4 MiB', passed=True,
                           peak_bytes=peak, limit=BYTE_LIMIT, samples=meter.samples if meter else 0))
        checks.append(dict(name='request deadlines respected', passed=True, **timings))
        assert run2.reap(signal.SIGTERM) == 0

        # Final formal restart: increment survives and 83 -> 82 is undoable.
        run3 = Service(home / 'run3', data)
        p3 = Peer(run3.ready())
        try:
            status = p3.call('status')
            assert (status['version'], status['undo_commits'], status['undo_oldest']) == (
                83, 1, 82), status
            pin = p3.call('pin')
            h = pin['handle']
            assert pin['version'] == 83
            sel = p3.call('select', handle=h, i=0)
            assert (sel['key'], sel['count']) == (LOW, tables['v83'][LOW])
            rows, _, _ = scan_all(p3, h)
            assert rows == sorted(tables['v83'].items())
            p3.call('release', handle=h)

            restored = p3.call('undo', expected=83, target=82)
            assert restored == dict(version=84, total=sum(tables['v82'].values()), target=82,
                                   commits=1, changed=1), restored
            pin84 = p3.call('pin')
            assert pin84['version'] == 84
            h84 = pin84['handle']
            rows, _, _ = scan_all(p3, h84)
            assert rows == sorted(tables['v82'].items())
            p3.call('release', handle=h84)
            checks.append(dict(name='restart preserves v83 increment and undo 83->82', passed=True))
        finally:
            p3.sock.close()
            assert run3.reap(signal.SIGTERM) == 0
    finally:
        if meter is not None and meter._thread.is_alive():
            meter.stop()
        for server in (server1, run2, run3):
            if server is not None and server.status is None:
                server.reap(signal.SIGKILL)

    return dict(label=label, passed=all(c['passed'] for c in checks),
                peak_bytes=peak, byte_limit=BYTE_LIMIT, changed_keys=changed,
                timings=timings, checks=checks)


def overlap_check(home):
    """Deterministic barrier: v81 rank/select finish while undo is paused."""
    home = Path(home)
    prep = prepare_v81(home, home / 'data', run2_phase='undo_before_root')
    reader = maint = None
    try:
        reader = Peer(prep.port)
        maint = Peer(prep.port)
        pin = reader.call('pin')
        assert pin['version'] == 81
        handle = pin['handle']
        rejected = maint.raw('undo', expected=81, target=72)
        assert rejected == {'ok': False, 'error': 'undo_expired'}, rejected

        (prep.server.home / 'arm').touch()
        from ranked_multiset_pages.service import receive, send
        send(maint.sock, {'op': 'undo', 'expected': 81, 'target': 73})
        wait_until(lambda: (prep.server.home / 'barrier').exists(), 10)

        rank_params = prep.spec['waves'][3]['queries']['fresh'][0][1]
        select_params = prep.spec['waves'][3]['queries']['fresh'][1][1]
        rank_answer = reader.call('rank', handle=handle, **rank_params)
        compare(rank_answer, prep.tables['v81'], 81, 'rank', rank_params)
        select_answer = reader.call('select', handle=handle, **select_params)
        compare(select_answer, prep.tables['v81'], 81, 'select', select_params)

        (prep.server.home / 'resume').touch()
        answer = receive(maint.sock, 17)
        assert answer['ok'] and answer['version'] == 82 and answer['changed'] == 126, answer
        again = reader.call('rank', handle=handle, **rank_params)
        compare(again, prep.tables['v81'], 81, 'rank', rank_params)
        reader.call('release', handle=handle)
        return dict(name='v81 rank/select complete before undo publication resumes', passed=True)
    finally:
        for peer in (reader, maint):
            if peer is not None:
                peer.sock.close()
        prep.server.reap(signal.SIGTERM)


def sigkill_branch(kind, home):
    """kind='before': kill before undo durable; kind='after': kill at durable hook."""
    assert kind in ('before', 'after')
    home = Path(home)
    phase = 'undo_before_root' if kind == 'before' else 'undo_durable'
    prep = prepare_v81(home, home / 'data', run2_phase=phase)
    peer = reader = None
    restarted = restart2 = None
    try:
        reader = Peer(prep.port)
        peer = Peer(prep.port)
        pin = reader.call('pin')
        assert pin['version'] == 81
        handle = pin['handle']

        (prep.server.home / 'arm').touch()
        from ranked_multiset_pages.service import receive, send
        send(peer.sock, {'op': 'undo', 'expected': 81, 'target': 73})
        wait_until(lambda: (prep.server.home / 'barrier').exists(), 10)
        kill_code = prep.server.reap(signal.SIGKILL)
        assert kill_code == -signal.SIGKILL, kill_code
        peer.sock.close(); reader.sock.close()
        peer = reader = None

        restarted = Service(home / 'restart1', home / 'data')
        p = Peer(restarted.ready())
        status = p.call('status')
        if kind == 'before':
            assert (status['version'], status['generation']) == (81, 2), status
            assert (status['undo_commits'], status['undo_oldest']) == (8, 73), status
            h = p.call('pin')['handle']
            rows, _, _ = scan_all(p, h)
            assert rows == sorted(prep.tables['v81'].items())
            p.call('release', handle=h)
            undone = p.call('undo', expected=81, target=73)
            assert undone == dict(version=82, total=sum(prep.tables['v73'].values()), target=73,
                                  commits=8, changed=126), undone
            assert p.call('status')['undo_commits'] == 0
        else:
            assert (status['version'], status['generation']) == (82, 3), status
            assert (status['undo_commits'], status['undo_oldest']) == (0, 82), status
            h = p.call('pin')['handle']
            rows, _, _ = scan_all(p, h)
            assert rows == sorted(prep.tables['v73'].items())
            p.call('release', handle=h)
            rejected = p.raw('undo', expected=82, target=73)
            assert rejected == {'ok': False, 'error': 'undo_expired'}, rejected

        # One subsequent ordinary write in each branch.
        wrote = p.call('apply', expected=82, changes=[[NEW_KEY, 5]])
        assert wrote == dict(version=83, total=sum(prep.tables['v82'].values()) + 5), wrote
        h = p.call('pin')['handle']
        sel = p.call('select', handle=h, i=0)
        # NEW_KEY is larger than every workload key but smaller than the two
        # int64 extremes; locate its ordinal via rank.
        rank = p.call('rank', handle=h, x=NEW_KEY)
        sel_new = p.call('select', handle=h, i=rank['rank'])
        assert (sel_new['key'], sel_new['count']) == (NEW_KEY, 5), sel_new
        p.call('release', handle=h)
        p.sock.close()
        assert restarted.reap(signal.SIGTERM) == 0
        restarted = None

        # Second restart: data and the correspondingly changed range survive.
        restart2 = Service(home / 'restart2', home / 'data')
        q = Peer(restart2.ready())
        status = q.call('status')
        assert status['version'] == 83 and (status['undo_commits'], status['undo_oldest']) == (1, 82), status
        h = q.call('pin')['handle']
        rank = q.call('rank', handle=h, x=NEW_KEY)
        sel_new = q.call('select', handle=h, i=rank['rank'])
        assert (sel_new['key'], sel_new['count']) == (NEW_KEY, 5), sel_new
        q.call('release', handle=h)
        undone = q.call('undo', expected=83, target=82)
        assert undone['version'] == 84 and undone['commits'] == 1, undone
        h84 = q.call('pin')['handle']
        rank = q.call('rank', handle=h84, x=NEW_KEY)
        assert rank['rank'] == sum(c for k, c in prep.tables['v82'].items() if k < NEW_KEY)
        sel = q.call('select', handle=h84, i=rank['rank'])
        assert sel['key'] != NEW_KEY
        q.call('release', handle=h84)
        q.sock.close()
        assert restart2.reap(signal.SIGTERM) == 0
        restart2 = None
        return dict(name=f'sigkill-undo-{kind}', passed=True,
                    restart_version=82 if kind == 'after' else 81)
    finally:
        for peer in (peer, reader):
            if peer is not None:
                peer.sock.close()
        for server in (prep.server, restarted, restart2):
            if server is not None and server.status is None:
                server.reap(signal.SIGKILL)


def environment():
    def text(path):
        try:
            return Path(path).read_text().strip()
        except OSError:
            return 'unknown'
    return dict(python=sys.version.split()[0], platform=sys.platform,
                cpu_max=text('/sys/fs/cgroup/cpu.max'),
                memory_max=text('/sys/fs/cgroup/memory.max'),
                pids_max=text('/sys/fs/cgroup/pids.max'))


def run_acceptance(root=None):
    root = Path(root) if root else Path(tempfile.mkdtemp(prefix='rmp-undo-'))
    root.mkdir(parents=True, exist_ok=True)
    rounds = []
    for index in range(4):
        label = 'warmup' if index == 0 else f'formal-{index}'
        rounds.append(full_round(root / f'r{index}', label))
    overlap = overlap_check(root / 'overlap')
    kill_before = sigkill_branch('before', root / 'kill-before')
    kill_after = sigkill_branch('after', root / 'kill-after')
    all_checks = [*rounds, overlap, kill_before, kill_after]
    passed = all(item['passed'] for item in all_checks)
    return dict(kind='rmp-undo-acceptance-v1', seed=SEED, wave_count=WAVE_COUNT,
                byte_limit=BYTE_LIMIT, root=str(root), environment=environment(),
                passed=passed, rounds=rounds, overlap=overlap,
                sigkill=[kill_before, kill_after])


if __name__ == '__main__':
    report = run_acceptance()
    print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')))
    sys.exit(0 if report['passed'] else 1)
