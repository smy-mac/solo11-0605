"""Reproducible mixed workload. Worker mode is launched by the baseline controller."""
import hashlib
import json
import math
from pathlib import Path
import random
import signal
import subprocess
import sys
import time

from tests.storage_transport import StoragePeer
from tests.support import PYTHON, ROOT, Peer, compare, dump, service, update, wait_until

SEED = 20831
ROLES = ('writer', 'old', 'fresh')


def plan():
    rng = random.Random(SEED)
    ordinary = [4*j-4096 for j in range(2048)]
    initial = [[key, rng.randint(1, 7)] for key in [-(1<<63), *ordinary, (1<<63)-1]]
    table = dict(initial)
    waves = []
    for wave in range(8):
        batches = []
        for batch in range(4):
            # Each slot is used once in a wave. Moving a key swaps the occupied
            # slot with a vacant neighbor and keeps the different-key count fixed.
            slots = rng.sample(range(batch*512, (batch+1)*512), 16 if batch % 2 == 0 else 8)
            rows = []
            for slot in slots:
                key = ordinary[slot]
                count = table[key]
                if batch % 2 == 0:
                    rows.append([key, -1 if count > 1 and rng.randrange(2) else 1])
                else:
                    new = 4*slot-4096 + (1 if key == 4*slot-4096 else 0)
                    ordinary[slot] = new
                    rows += [[key, -count], [new, rng.randint(1, 7)]]
            update(table, rows)
            batches.append(rows)
        queries = {}
        for role in ('old', 'fresh'):
            upper = sum(dict(initial).values()) if role == 'old' else sum(table.values())
            pivot = rng.randrange(-4096, 4096)
            queries[role] = [['rank', {'x': pivot}], ['select', {'i': rng.randrange(upper)}],
                             ['neighbors', {'x': pivot}],
                             ['scan', {'lo': pivot-200, 'hi': pivot+200, 'after': pivot-91, 'limit': 31}]]
        waves.append(dict(batches=batches, compact=wave in (3, 7), queries=queries))
    return dict(initial=initial, waves=waves,
                synchronization={'start':['writer', 'old'], 'after_writer':['fresh'],
                                 'barrier':list(ROLES), 'old_pin':'before_first_wave'})


def input_digest(value):
    return hashlib.sha256(dump(value).encode('ascii')).hexdigest()


def publish(path, value):
    temp = path.with_suffix('.tmp')
    temp.write_text(dump(value), encoding='ascii')
    temp.replace(path)


def worker(home, role, port):
    home = Path(home)
    spec = json.loads((home/'plan.json').read_text())
    initial_version = math.ceil(len(spec['initial'])/32)
    peer_type = StoragePeer if port.startswith('file:') else Peer
    with peer_type(port) as peer:
        pinned = peer.call('pin') if role == 'old' else None
        publish(home/f'{role}-ready', pinned)
        version = initial_version
        for index, wave in enumerate(spec['waves']):
            wait_until((home/f'go-{index}').exists, 90)
            results = []
            if role == 'writer':
                for changes in wave['batches']:
                    results.append(peer.call('apply', expected=version, changes=changes))
                    version += 1
                if wave['compact']:
                    results.append(peer.call('compact'))
            else:
                if role == 'fresh':
                    wait_until((home/f'writer-{index}').exists, 90)
                    pinned = peer.call('pin')
                for op, params in wave['queries'][role]:
                    start = time.monotonic_ns()
                    answer = peer.call(op, handle=pinned['handle'], **params)
                    results.append(dict(result=answer, ns=time.monotonic_ns()-start))
                if role == 'fresh':
                    peer.call('release', handle=pinned['handle'])
            publish(home/f'{role}-{index}', dict(results=results, pinned=pinned))
        if role == 'old':
            wait_until((home/'finish').exists, 90)
            peer.call('release', handle=pinned['handle'])
    print(dump(dict(role=role, waves=len(spec['waves']))), flush=True)


def verify(home, spec):
    old = dict(spec['initial'])
    current = old.copy()
    initial_version = math.ceil(len(old)/32)
    version, generation = initial_version, 1
    samples = []
    for index, wave in enumerate(spec['waves']):
        writer = json.loads((home/f'writer-{index}').read_text())['results']
        assert len(writer) == len(wave['batches'])+wave['compact']
        for changes, result in zip(wave['batches'], writer):
            update(current, changes)
            version += 1
            assert result == dict(version=version, total=sum(current.values()))
        if wave['compact']:
            generation += 1
            assert writer[-1] == dict(version=version, generation=generation)
        for role, table, expected in [('old', old, initial_version), ('fresh', current, version)]:
            out = json.loads((home/f'{role}-{index}').read_text())
            assert (out['pinned']['version'], out['pinned']['total']) == (expected, sum(table.values()))
            queries = wave['queries'][role]
            assert len(out['results']) == len(queries)
            for (op, params), entry in zip(queries, out['results']):
                compare(entry['result'], table, expected, op, params)
                assert entry['ns'] > 0
                samples.append(dict(wave=index+1, reader=role, operation=op, latency_ns=entry['ns'],
                                    page_reads=entry['result']['page_reads'], cache_hits=entry['result']['cache_hits']))
    assert len(samples) == 64
    return samples


def mixed_round(home, spec, *, storage_only=False):
    home.mkdir()
    publish(home/'plan.json', spec)
    clients = []
    with service(home/'service', home/'data', storage_only=storage_only) as server:
        port = server.ready()
        peer_type = StoragePeer if storage_only else Peer
        with peer_type(port) as control:
            version = 0
            for start in range(0, len(spec['initial']), 32):
                result = control.call('apply', expected=version, changes=spec['initial'][start:start+32])
                version += 1
                assert result['version'] == version
            assert control.call('status')['keys'] == 2050
            try:
                for role in ROLES:
                    args = [PYTHON, '-B', '-m', 'tests.workload', str(home), role, str(port)]
                    out, err = home/f'{role}.stdout', home/f'{role}.stderr'
                    with out.open('wb') as stdout, err.open('wb') as stderr:
                        process = subprocess.Popen(args, cwd=ROOT, stdout=stdout, stderr=stderr)
                    clients.append((process, args, out, err))

                def completed(paths):
                    for (process, args, _, _), path in zip(clients, paths):
                        code = process.poll()
                        assert code is None or (code == 0 and path.exists()), (args, code)
                    return all(path.exists() for path in paths)

                wait_until(lambda: completed([home/f'{role}-ready' for role in ROLES]))
                started = time.monotonic()
                for index in range(len(spec['waves'])):
                    (home/f'go-{index}').touch()
                    remaining = started+90-time.monotonic()
                    wait_until(lambda: completed([home/f'{role}-{index}' for role in ROLES]), remaining)
                elapsed = time.monotonic()-started
                assert 0 < elapsed <= 90
                # Old view is still held through both compactions.
                held = control.call('status')
                assert held['generation'] == 3 and held['pending_bytes'] > 0
                (home/'finish').touch()
                for process, args, _, _ in clients:
                    assert process.wait(timeout=5) == 0, args
                wait_until(lambda: control.call('status')['pending_bytes'] == 0)
                samples = verify(home, spec)
            finally:
                for process, args, out, err in clients:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
                    print('client', args, 'pid', process.pid, 'exit', process.returncode, flush=True)
                    for label, path in [('stdout', out), ('stderr', err)]:
                        print(f'[{label}]', flush=True)
                        print(path.read_text(errors='replace'), end='', flush=True)
        assert server.reap(signal.SIGTERM) == 0
    assert server.rss is not None and server.rss > 0
    return dict(throughput=32/elapsed, seconds=elapsed, peak_rss_kib=server.rss,
                service_pid=server.proc.pid, queries=samples)


if __name__ == '__main__':
    worker(*sys.argv[1:])
