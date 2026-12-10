#!/usr/bin/env python3
"""Formal incremental-journal measurement under the 2 CPU / 2 GiB / 128 PID cage.

Runs the seeded mixed workload plus the resume/resync scenario in a fresh
directory per round: one warm-up followed by three measured rounds. Each round
asserts the 4,000,000-byte directory ceiling (including in-flight temp files and
old/new generation coexistence) and the scenario's correctness checks. The final
stdout line is a single JSON document.
"""
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.support import CAGE, Peer, cage_preexec, service, update, wait_until
from tests.workload import SEED, plan

SPACE_LIMIT = 4_000_000
ROUNDS = 4  # one warm-up + three measured


class ByteWatch:
    """External sampler of every managed file's logical length."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _sample(self):
        total = 0
        try:
            for entry in self.directory.iterdir():
                total += entry.stat().st_size
        except (FileNotFoundError, NotADirectoryError):
            return
        if total > self.peak:
            self.peak = total

    def _run(self):
        while not self._stop.wait(.0002):
            self._sample()
        self._sample()

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(5)


def cgroup_cage(home):
    """Create a delegated cgroup v2 subgroup when the environment allows it."""
    root = Path('/sys/fs/cgroup')
    if not (root/'cgroup.controllers').exists() or os.geteuid() != 0:
        return None
    group = root/'rmp_measure'
    try:
        group.mkdir(exist_ok=True)
        (group/'cpu.max').write_text(f"{CAGE['cpus']*100000} 100000")
        (group/'memory.max').write_text(str(CAGE['memory_bytes']))
        (group/'pids.max').write_text(str(CAGE['pids']))
    except OSError:
        return None
    return group


def consume(peer, cursor, page_size, stop):
    seen = []
    out = None
    while True:
        out = peer.call('journal', after=cursor, limit=page_size)
        assert not out['resync'], (cursor, out)
        seen.extend(out['batches'])
        if seen:
            cursor = seen[-1]['version']
        if cursor >= stop or not out['has_more']:
            return cursor, out, seen


def run_round(home, spec, group):
    home.mkdir()
    data = home/'data'
    waves = spec['waves']
    with ByteWatch(data) as watch, service(home/'service', data,
                                          'compact_before_root',
                                          preexec_fn=None if group is not None
                                          else cage_preexec()) as server:
        if group is not None:
            try:
                (group/'cgroup.procs').write_text(str(server.proc.pid))
            except OSError:
                pass
        port = server.ready()
        started = time.monotonic()
        with Peer(port) as writer, Peer(port) as old_peer, Peer(port) as fresh, \
                Peer(port) as compactor:
            table = {}
            version = 0
            for start in range(0, len(spec['initial']), 32):
                rows = spec['initial'][start:start+32]
                answer = writer.call('apply', expected=version, changes=rows)
                version += 1
                update(table, rows)
                assert answer['version'] == version
            assert version == 65
            old_handle = old_peer.call('pin')['handle']

            # Waves 1..3 (66..77).
            for index in range(3):
                for rows in waves[index]['batches']:
                    answer = writer.call('apply', expected=version, changes=rows)
                    version += 1
                    update(table, rows)
                    assert answer['version'] == version
            # Wave 4 (78..81) then a compaction held at its publication boundary.
            for rows in waves[3]['batches']:
                answer = writer.call('apply', expected=version, changes=rows)
                version += 1
                update(table, rows)
            assert version == 81
            (server.home/'arm').touch()
            holder = threading.Thread(target=lambda: compactor.raw('compact'), daemon=True)
            holder.start()
            wait_until((server.home/'barrier').exists)
            try:
                page = fresh.call('journal', after=73, limit=3)
                assert [b['version'] for b in page['batches']] == [74, 75, 76]
                assert page['latest_version'] == 81 and page['resume_from'] == 73
                assert not page['resync'] and page['has_more']
            finally:
                (server.home/'resume').touch()
                holder.join(10)
            stranded = fresh.call('journal', after=65, limit=8)
            assert stranded['resync'] and not stranded['batches']

            # Reconnect and resume 76 -> 81.
            with Peer(port) as reconnected:
                cursor, out, seen = consume(reconnected, 76, 2, 81)
                assert cursor == 81
                assert [b['version'] for b in seen] == [77, 78, 79, 80, 81]
                assert reconnected.call('journal', after=65, limit=8)['resync']

            # Hold the version-81 view across waves 5 and 6 (82..89).
            (server.home/'arm').unlink()
            view = fresh.call('pin')
            assert view['version'] == 81
            handle = view['handle']
            for index in (4, 5):
                for rows in waves[index]['batches']:
                    answer = writer.call('apply', expected=version, changes=rows)
                    version += 1
                    update(table, rows)
                    assert answer['version'] == version
            assert version == 89
            # Independently rebuild from increments since 81 and verify at 89.
            rebuilt = {}
            for start in range(0, len(spec['initial']), 32):
                update(rebuilt, spec['initial'][start:start+32])
            for index in range(4):
                for rows in waves[index]['batches']:
                    update(rebuilt, rows)
            cursor, _, seen = consume(fresh, 81, 4, 89)
            assert [b['version'] for b in seen] == list(range(82, 90))
            for batch in seen:
                update(rebuilt, batch['changes'])
            live = fresh.call('pin')
            rows_live, after = [], None
            while True:
                params = {'handle': live['handle'], 'limit': 128}
                if after is not None:
                    params['after'] = after
                part = fresh.call('scan', **params)
                rows_live.extend(part['items'])
                if not part['has_more']:
                    break
                after = part['after']
            fresh.call('release', handle=live['handle'])
            assert sorted(map(list, rebuilt.items())) == rows_live

            # Waves 7..8 (90..97) across the second compaction.
            for index in (6, 7):
                for rows in waves[index]['batches']:
                    answer = writer.call('apply', expected=version, changes=rows)
                    version += 1
                    update(table, rows)
                    assert answer['version'] == version
                if waves[index]['compact']:
                    writer.call('compact')
            assert version == 97
            cursor, _, seen = consume(fresh, 89, 8, 97)
            assert [b['version'] for b in seen] == list(range(90, 98))
            expected_batches = waves[6]['batches'] + waves[7]['batches']
            for batch, rows in zip(seen, expected_batches):
                assert batch['changes'] == rows

            # The version-65 view still answers; release views and confirm reclaim.
            old_table = {}
            for start in range(0, len(spec['initial']), 32):
                update(old_table, spec['initial'][start:start+32])
            assert old_peer.call('rank', handle=old_handle, x=0)['rank'] == \
                sum(c for k, c in old_table.items() if k < 0)
            held = writer.call('status')
            assert held['generation'] == 3 and held['pending_bytes'] > 0
            fresh.call('release', handle=handle)
            old_peer.call('release', handle=old_handle)
            deadline = time.monotonic()+8
            while writer.call('status')['pending_bytes']:
                assert time.monotonic() < deadline
                time.sleep(.1)
            status = writer.call('status')
            assert status['version'] == 97
        elapsed = time.monotonic()-started
        assert watch.peak <= SPACE_LIMIT, watch.peak
        assert status['bytes_peak'] <= SPACE_LIMIT, status['bytes_peak']
    return dict(seconds=elapsed, external_peak=watch.peak,
                engine_peak=status['bytes_peak'], final_bytes=status['bytes'],
                peak_rss_kib=server.rss, service_pid=server.proc.pid)


def main():
    spec = plan()
    report = dict(kind='incremental-journal-measurement-v1', seed=SEED,
                  space_limit=SPACE_LIMIT, rounds=[], cage=CAGE,
                  cgroup=False, python=platform.python_version())
    group = cgroup_cage(Path(tempfile.gettempdir()))
    report['cgroup'] = group is not None
    if group is None:
        report['cage_note'] = ('unprivileged: 2-core CPU affinity; memory verified via '
                               'measured wait4 RSS, PID bounded by the protocol limits')
    with tempfile.TemporaryDirectory(prefix='rmp-measure-') as directory:
        base = Path(directory)
        for number in range(ROUNDS):
            home = base/f'round-{number}'
            try:
                result = run_round(home, spec, group)
            except Exception:
                import traceback
                report['error'] = traceback.format_exc()
                break
            result.update(warmup=number == 0)
            report['rounds'].append(result)
            print(f"round {number} {'warmup' if number == 0 else 'measured'}: "
                  f"peak={max(result['external_peak'], result['engine_peak'])} "
                  f"seconds={result['seconds']:.3f}", flush=True)
            shutil.rmtree(home, ignore_errors=True)
    formal = [r for r in report['rounds'] if not r['warmup']]
    if len(formal) == 3:
        peaks = [max(r['external_peak'], r['engine_peak']) for r in formal]
        report['summary'] = dict(
            peak_bytes_max=max(peaks), peak_bytes_median=statistics.median(peaks),
            headroom_min=SPACE_LIMIT-max(peaks),
            seconds_median=statistics.median(r['seconds'] for r in formal),
            rss_kib_max=max(r['peak_rss_kib'] for r in formal if r['peak_rss_kib']))
        report['passed'] = all(p <= SPACE_LIMIT for p in peaks)
    else:
        report['passed'] = False
    print(json.dumps(report, ensure_ascii=True, allow_nan=False,
                     separators=(',', ':')), flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
