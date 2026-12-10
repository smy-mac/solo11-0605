"""Deterministic claim-batch acceptance scenario and SIGKILL recovery regression.

The timeline replays the repository's seed-20831 mixed workload input exactly
(``tests.workload.plan``), preloads its 2,050 keys in batches of at most 32
to logical version 65, then drives the three-connection handoff described in
the task:

* connection 1 claims 105 expanded elements from ordinal 0 at version 65
  (26 distinct keys; key -4000 contributes exactly one copy and keeps six);
* connection 2 holds a fixed version-65 view and answers rank/select while the
  claim is paused at its pre-root durability barrier, then keeps answering the
  frozen version after the version-67 writes and online compaction;
* connection 3 performs the two version-67 increments (minimum key +2, maximum
  key +1) and the compaction; the old generation is reclaimed after the old
  view is released even though the batch is still pending;
* a replacement connection retrieves the unchanged batch and returns it at
  version 68, preserving both writer increments;
* a second batch is claimed and settled, and the old id is rejected for both
  return and settle.

A background sampler sums the logical lengths of every file in the data
directory so the 2 MiB peak contract is measured including in-flight data,
temp files and generation coexistence.

``run_sigkill_regression`` covers four real-process SIGKILL branches for claim
and return at the pre-root and post-durability barriers, each followed by
restart verification, one ordinary write and a second restart.
"""
import os
from pathlib import Path
import threading
import time

from ranked_multiset_pages.service import receive, send
from tests.support import Peer, Service, wait_until
from tests.workload import plan

PEAK_LIMIT = 2_097_152
SEED = 20831
CLAIM_START = 0
CLAIM_COUNT = 105
CLAIM_EXPECTED_VERSION = 65
CLAIM_VERSION = 66
WRITER_VERSION = 67
RETURN_VERSION = 68
NEXT_CLAIM_COUNT = 37
NEXT_CLAIM_VERSION = 69

# Exact geometry pinned by the seed-20831 input; re-derived independently in
# ``independent_claim`` and asserted against the protocol answers.
EXPECTED_CLAIM_KEYS = 26
EXPECTED_CLAIM_MINUS_4000_TAKE = 1
EXPECTED_CLAIM_MINUS_4000_REMAIN = 6


class ScenarioFailure(AssertionError):
    pass


def independent_claim(table, start, count):
    """Expand ``table`` (independent multiplicity map) and slice ordinals.

    Returns ascending ``[[key, taken], ...]`` rows intersecting
    ``[start, start+count)``; endpoints may fall inside one key's block.
    """
    rows = []
    cursor = 0
    end = start + count
    for key, multiplicity in sorted(table.items()):
        block_first = cursor
        block_end = cursor + multiplicity
        cursor = block_end
        if block_end <= start:
            continue
        if block_first >= end:
            break
        take = min(end, block_end) - max(start, block_first)
        if take > 0:
            rows.append([key, take])
    if sum(take for _, take in rows) != count:
        raise ScenarioFailure('independent oracle did not cover the full range')
    return rows


def apply_rows(table, rows):
    for key, delta in rows:
        count = table.get(key, 0) + delta
        if count < 0:
            raise ScenarioFailure(f'oracle negative count at {key}')
        if count:
            table[key] = count
        else:
            table.pop(key, None)
    return table


def dir_logical_size(path):
    total = 0
    for entry in os.scandir(path):
        try:
            info = entry.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        if entry.is_file(follow_symlinks=False):
            total += info.st_size
    return total


class DiskPeakSampler(threading.Thread):
    """Poll the data directory and track the peak sum of logical file lengths."""

    def __init__(self, directory, interval=0.001):
        super().__init__(daemon=True)
        self.directory = Path(directory)
        self.interval = interval
        self._stop_event = threading.Event()
        self.peak = 0
        self.samples = 0
        self.per_file_peak = {}
        self.started_at = time.monotonic()

    def run(self):
        while not self._stop_event.is_set():
            total = 0
            try:
                with os.scandir(self.directory) as listing:
                    for entry in listing:
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        if not entry.is_file(follow_symlinks=False):
                            continue
                        total += info.st_size
                        old = self.per_file_peak.get(entry.name, 0)
                        if info.st_size > old:
                            self.per_file_peak[entry.name] = info.st_size
            except FileNotFoundError:
                pass
            if total > self.peak:
                self.peak = total
            self.samples += 1
            self._stop_event.wait(self.interval)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=2)

    def snapshot(self):
        return dir_logical_size(self.directory)


def cgroup_limits():
    def text(name):
        try:
            return Path('/sys/fs/cgroup', name).read_text().strip()
        except OSError:
            return None
    return dict(cpu_max=text('cpu.max'), memory_max=text('memory.max'),
                pids_max=text('pids.max'), pids_current=text('pids.current'),
                memory_current=text('memory.current'))


def expect_error(peer, op, **params):
    answer = peer.raw(op, **params)
    if answer.get('ok') is not False:
        raise ScenarioFailure(f'expected {op} to fail, got {answer!r}')
    return answer.get('error')


def verify_table(peer, handle, table, version, label):
    """Check the complete ordered result via scan and every block boundary."""
    started = time.monotonic()
    collected = []
    scan = {'limit': 128}
    scan_pages = 0
    while True:
        answer = peer.call('scan', handle=handle, **scan)
        if answer.get('version') != version:
            raise ScenarioFailure(f'{label}: scan version {answer.get("version")} != {version}')
        scan_pages += 1
        collected.extend([tuple(row) for row in answer['items']])
        if not answer['has_more']:
            break
        scan['after'] = answer['after']
    expected_rows = sorted((key, count) for key, count in table.items())
    if collected != expected_rows:
        for index, (got, want) in enumerate(zip(collected, expected_rows)):
            if got != want:
                raise ScenarioFailure(f'{label}: ordered scan mismatch at {index}: {got} != {want}')
        raise ScenarioFailure(
            f'{label}: scan length {len(collected)} != table keys {len(expected_rows)}')
    first = 0
    boundary_calls = 0
    for key, count in expected_rows:
        rank_answer = peer.call('rank', handle=handle, x=key)
        if rank_answer.get('version') != version:
            raise ScenarioFailure(f'{label}: rank version {rank_answer.get("version")} != {version}')
        rank = rank_answer['rank']
        boundary_calls += 1
        if rank != first:
            raise ScenarioFailure(f'{label}: rank({key})={rank} expected {first}')
        at_first = peer.call('select', handle=handle, i=first)
        if at_first.get('version') != version:
            raise ScenarioFailure(f'{label}: select version != {version}')
        boundary_calls += 1
        if (at_first['key'], at_first['count'], at_first['first']) != (key, count, first):
            raise ScenarioFailure(f'{label}: select({first})={at_first} want {(key, count, first)}')
        at_last = peer.call('select', handle=handle, i=first + count - 1)
        if at_last.get('version') != version:
            raise ScenarioFailure(f'{label}: select version != {version}')
        boundary_calls += 1
        if (at_last['key'], at_last['count'], at_last['first']) != (key, count, first):
            raise ScenarioFailure(
                f'{label}: select({first + count - 1})={at_last} want {(key, count, first)}')
        first += count
    return dict(label=label, keys=len(expected_rows), total=first, scan_pages=scan_pages,
                boundary_calls=boundary_calls, elapsed_s=time.monotonic() - started)


def preload(peer, spec):
    version = 0
    for start in range(0, len(spec['initial']), 32):
        answer = peer.call('apply', expected=version, changes=spec['initial'][start:start + 32])
        version += 1
        if answer['version'] != version:
            raise ScenarioFailure(f'preload version mismatch at batch {start}: {answer}')
    status = peer.call('status')
    if status['version'] != 65 or status['keys'] != 2050:
        raise ScenarioFailure(f'preload did not reach v65/2050 keys: {status}')
    return status


def _service_logs(svc):
    return dict(stdout=svc.out.read_text(errors='replace') if svc.out.exists() else '',
                stderr=svc.err.read_text(errors='replace') if svc.err.exists() else '')


def run_timeline(home, spec=None, *, round_label='round'):
    """One complete warmup/formal timeline in a fresh independent directory."""
    home = Path(home)
    home.mkdir(parents=True, exist_ok=True)
    if spec is None:
        spec = plan()
    data = home / 'data'
    svc_home = home / 'service-home'
    report = dict(round=round_label, checks=[], phases={})

    def check(name, passed, detail=None):
        row = dict(name=name, passed=bool(passed))
        if detail is not None:
            row['detail'] = detail
        report['checks'].append(row)
        if not passed:
            raise ScenarioFailure(f'{round_label}: {name} failed: {detail}')

    svc = Service(svc_home, data, phase='claim_before_root')
    sampler = None
    claimer = reader = writer = successor = None
    try:
        port = svc.ready()
        claimer = Peer(port)
        reader = Peer(port)
        writer = Peer(port)

        oracle_v65 = dict(spec['initial'])
        preload(writer, spec)
        check('preload reaches version 65 with 2050 keys', True)
        size_at_v65 = dir_logical_size(data)
        report['phases']['size_at_v65'] = size_at_v65

        sampler = DiskPeakSampler(data)
        sampler.start()

        # Connection 2 pins the fixed version-65 view before the claim.
        pinned = reader.call('pin')
        check('old view pinned at version 65',
              pinned['version'] == 65 and pinned['total'] == sum(oracle_v65.values()), pinned)
        handle = pinned['handle']

        expected_items = independent_claim(oracle_v65, CLAIM_START, CLAIM_COUNT)
        check('independent oracle claim geometry',
              len(expected_items) == EXPECTED_CLAIM_KEYS
              and dict(expected_items).get(-4000) == EXPECTED_CLAIM_MINUS_4000_TAKE,
              dict(keys=len(expected_items), minus_4000=dict(expected_items).get(-4000)))

        # Arm the pre-root barrier and send the claim without waiting for reply.
        (svc_home / 'arm').touch()
        claim_request = dict(op='claim', expected=CLAIM_EXPECTED_VERSION,
                             start=CLAIM_START, count=CLAIM_COUNT)
        send(claimer.sock, claim_request)
        wait_until(lambda: (svc_home / 'barrier').exists(), 10)

        # While the claim is paused before its root publication (and no writer is
        # active), the fixed reader must finish the v65 rank/select boundary
        # probes inside the original five-second request deadline.
        probes = {}
        for name, params, want in [
            ('rank_before_minus_4000', dict(op='rank', handle=handle, x=-4000),
             {'rank': 104}),
            ('select_claim_left_boundary', dict(op='select', handle=handle, i=0),
             {'key': -(1 << 63), 'count': 6, 'first': 0}),
            ('select_last_fully_claimed_ordinal', dict(op='select', handle=handle, i=103),
             {'key': -4004, 'count': 1, 'first': 103}),
            ('select_minus_4000_first_copy', dict(op='select', handle=handle, i=104),
             {'key': -4000, 'count': 7, 'first': 104}),
            ('select_claim_end_inside_minus_4000', dict(op='select', handle=handle, i=104),
             {'key': -4000, 'count': 7, 'first': 104}),
        ]:
            started = time.monotonic()
            answer = reader.raw(**params)
            elapsed = time.monotonic() - started
            probes[name] = dict(elapsed_s=elapsed, answer=answer)
            check(f'barrier probe {name} matches v65',
                  answer.get('ok') and all(answer.get(k) == v for k, v in want.items())
                  and answer.get('version') == 65, answer)
            check(f'barrier probe {name} within 5s deadline', elapsed < 5.0,
                  dict(elapsed_s=elapsed))
        report['phases']['barrier_probes'] = probes

        # Let the claim publish.
        (svc_home / 'resume').touch()
        claim_answer = receive(claimer.sock, 17)
        if not claim_answer.get('ok'):
            raise ScenarioFailure(f'claim rejected after resume: {claim_answer}')
        check('claim advances to version 66', claim_answer['version'] == CLAIM_VERSION, claim_answer)
        check('claim returns 26 ascending keys',
              len(claim_answer['items']) == EXPECTED_CLAIM_KEYS
              and claim_answer['items'] == expected_items
              and [k for k, _ in claim_answer['items']]
              == sorted(k for k, _ in claim_answer['items']),
              claim_answer['items'])
        check('claim takes exactly one copy of -4000',
              dict(claim_answer['items'])[-4000] == EXPECTED_CLAIM_MINUS_4000_TAKE)
        bid1 = claim_answer['batch']
        check('claim carries a batch id', type(bid1) is str and len(bid1) >= 16, bid1)
        report['phases']['claim'] = dict(version=claim_answer['version'], batch=bid1,
                                         items=claim_answer['items'])

        oracle_v66 = apply_rows(dict(oracle_v65),
                                [[k, -take] for k, take in expected_items])
        check('v66 oracle leaves six copies of -4000', oracle_v66[-4000] == 6,
              oracle_v66.get(-4000))
        status66 = writer.call('status')
        check('status at v66 reflects decrement',
              status66['version'] == 66 and status66['keys'] == len(oracle_v66)
              and status66['total'] == sum(oracle_v66.values()), status66)

        # Current-set complete verification at v66 on a fresh writer view.
        fresh66 = writer.call('pin')
        try:
            report['phases']['verify_v66'] = verify_table(
                writer, fresh66['handle'], oracle_v66, 66, f'{round_label}:v66')
        finally:
            writer.call('release', handle=fresh66['handle'])

        # Connection 3: the two ordinary increments in one batch -> version 67.
        increments = [[-(1 << 63), 2], [(1 << 63) - 1, 1]]
        write_answer = writer.call('apply', expected=66, changes=increments)
        check('writer batch advances to version 67',
              write_answer['version'] == WRITER_VERSION
              and write_answer['total'] == sum(oracle_v66.values()) + 3, write_answer)
        oracle_v67 = apply_rows(dict(oracle_v66), increments)
        compact_answer = writer.call('compact')
        check('online compaction switches generation, keeps version 67',
              compact_answer['version'] == 67 and compact_answer['generation'] == 2,
              compact_answer)
        status67 = writer.call('status')
        check('compaction leaves old generation pending while old view is pinned',
              status67['generation'] == 2 and status67['pending_bytes'] > 0, status67)
        report['phases']['status_after_compact'] = {k: status67[k] for k in (
            'version', 'generation', 'page_end', 'wal_end', 'bytes', 'pinned',
            'pending_bytes', 'reclaimed_bytes')}

        # The fixed reader still answers the complete version-65 ordered table.
        report['phases']['verify_old_v65_after_compact'] = verify_table(
            reader, handle, oracle_v65, 65, f'{round_label}:old-v65')
        old_answers_version = True  # verify_table asserts every answer version via compare? no:
        # verify_table does not check the version field; do an explicit pin-shaped check.
        probe = reader.call('select', handle=handle, i=0)
        check('old view still reports version 65 after compaction', probe['version'] == 65, probe)

        # Release the old view; the old generation must be reclaimed even though
        # the claimed batch is still pending.  File unlink and the reclaimed
        # counter update are separate steps in _collect, so wait for both.
        reader.call('release', handle=handle)
        wait_until(lambda: writer.call('status')['pending_bytes'] == 0, 10)
        wait_until(lambda: writer.call('status')['reclaimed_bytes'] > 0, 10)
        names_after_release = {entry.name for entry in data.iterdir() if entry.is_file()}
        status_reclaimed = writer.call('status')
        check('old generation files reclaimed after view release',
              names_after_release == {'ROOT', 'g2.pages', 'g2.wal'}
              and status_reclaimed['reclaimed_bytes'] > 0,
              dict(names=sorted(names_after_release),
                   reclaimed=status_reclaimed['reclaimed_bytes']))
        report['phases']['after_old_release'] = dict(
            names=sorted(names_after_release),
            reclaimed_bytes=status_reclaimed['reclaimed_bytes'])

        # Connection 1 hands off: drop the claimer connection; a replacement
        # connection (successor process) retrieves the untouched batch.
        claimer.sock.close()
        claimer = None
        successor = Peer(port)
        viewed = successor.call('batch')['batch']
        check('new connection retrieves the same pending batch',
              viewed is not None and viewed['id'] == bid1
              and viewed['version'] == CLAIM_VERSION and viewed['items'] == expected_items,
              viewed)
        report['phases']['handoff_batch'] = viewed

        # Return by id on top of the current v67 set -> version 68.
        return_answer = successor.call('return', batch=bid1)
        check('return advances to version 68', return_answer['version'] == RETURN_VERSION,
              return_answer)
        window_peak = sampler.peak
        report['phases']['peak_bytes_through_v68'] = window_peak
        check('data directory logical-size peak through v68 <= 2 MiB',
              window_peak <= PEAK_LIMIT,
              dict(peak=window_peak, limit=PEAK_LIMIT, per_file_peak=sampler.per_file_peak))

        oracle_v68 = apply_rows(dict(oracle_v67),
                                [[k, take] for k, take in expected_items])
        check('v68 restores all claimed multiplicities and keeps writer increments',
              oracle_v68 == apply_rows(dict(oracle_v65), increments)
              and oracle_v68[-(1 << 63)] == 8 and oracle_v68[(1 << 63) - 1] == 2,
              dict(min_key=oracle_v68[-(1 << 63)], max_key=oracle_v68[(1 << 63) - 1],
                   keys=len(oracle_v68), total=sum(oracle_v68.values())))
        check('batch cleared after return', successor.call('batch')['batch'] is None)
        status68 = writer.call('status')
        check('status at v68', status68['version'] == 68 and status68['keys'] == 2050
              and status68['total'] == sum(oracle_v68.values()), status68)

        fresh68 = successor.call('pin')
        try:
            report['phases']['verify_v68'] = verify_table(
                successor, fresh68['handle'], oracle_v68, 68, f'{round_label}:v68')
        finally:
            successor.call('release', handle=fresh68['handle'])
        # Explicit endpoint checks for the two writer increments.
        pin68 = successor.call('pin')
        try:
            first_low = successor.call('select', handle=pin68['handle'], i=0)
            last_total = sum(oracle_v68.values())
            first_high = successor.call('select', handle=pin68['handle'], i=last_total - 1)
            rank_high = successor.call('rank', handle=pin68['handle'], x=(1 << 63) - 1)['rank']
            check('v68 minimum key holds original 6 + writer 2 = 8',
                  (first_low['key'], first_low['count'], first_low['first'])
                  == (-(1 << 63), 8, 0) and first_low['version'] == 68, first_low)
            check('v68 maximum key holds original 1 + writer 1 = 2',
                  (first_high['key'], first_high['count'], first_high['first'])
                  == ((1 << 63) - 1, 2, last_total - 2)
                  and rank_high == last_total - 2,
                  dict(select=first_high, rank=rank_high, total=last_total))
        finally:
            successor.call('release', handle=pin68['handle'])

        # The old id is dead after return and cannot touch a later batch.
        check('old returned id rejected by return',
              expect_error(successor, 'return', batch=bid1) == 'unknown_batch')
        check('old returned id rejected by settle',
              expect_error(successor, 'settle', batch=bid1) == 'unknown_batch')

        # Claim the next batch (37 elements from ordinal 0; 9 distinct keys).
        next_items = independent_claim(oracle_v68, 0, NEXT_CLAIM_COUNT)
        next_claim = successor.call('claim', expected=68, start=0, count=NEXT_CLAIM_COUNT)
        check('next claim reaches version 69 with 9 keys',
              next_claim['version'] == NEXT_CLAIM_VERSION
              and next_claim['items'] == next_items and len(next_items) == 9, next_claim)
        bid2 = next_claim['batch']
        oracle_v69 = apply_rows(dict(oracle_v68), [[k, -t] for k, t in next_items])
        viewed2 = successor.call('batch')['batch']
        check('new batch view matches claim',
              viewed2['id'] == bid2 and viewed2['version'] == 69
              and viewed2['items'] == next_items, viewed2)

        # The old id must neither return multiplicities nor settle the new batch.
        check('old id cannot return while B2 pending',
              expect_error(successor, 'return', batch=bid1) == 'unknown_batch')
        check('old id cannot settle new batch',
              expect_error(successor, 'settle', batch=bid1) == 'unknown_batch')
        still = successor.call('batch')['batch']
        check('B2 untouched by stale-id attempts',
              still['id'] == bid2 and still['items'] == next_items
              and still['version'] == 69, still)

        settle_answer = successor.call('settle', batch=bid2)
        check('settle clears B2 without changing version',
              settle_answer['version'] == 69 and successor.call('batch')['batch'] is None,
              settle_answer)
        check('settled id cannot return',
              expect_error(successor, 'return', batch=bid2) == 'unknown_batch')
        check('settled id cannot settle again',
              expect_error(successor, 'settle', batch=bid2) == 'unknown_batch')

        fresh69 = writer.call('pin')
        try:
            report['phases']['verify_v69'] = verify_table(
                writer, fresh69['handle'], oracle_v69, 69, f'{round_label}:v69')
        finally:
            writer.call('release', handle=fresh69['handle'])
        status69 = writer.call('status')
        check('final status version 69', status69['version'] == 69
              and status69['keys'] == len(oracle_v69)
              and status69['total'] == sum(oracle_v69.values()), status69)

        report['peak_bytes'] = sampler.peak
        report['peak_limit'] = PEAK_LIMIT
        report['peak_within_limit'] = sampler.peak <= PEAK_LIMIT
        report['size_at_v65'] = size_at_v65
        report['final_dir_size'] = dir_logical_size(data)
        report['samples'] = sampler.samples
        report['ok'] = True
        return report
    finally:
        if sampler is not None:
            sampler.stop()
        for peer in (claimer, reader, writer, successor):
            if peer is not None:
                try:
                    peer.sock.close()
                except OSError:
                    pass
        exit_code = svc.reap(15, 10)
        report['service_exit'] = exit_code
        if exit_code != 0:
            report['logs'] = _service_logs(svc)
        # Keep the directory on failure for inspection; caller decides cleanup.


KILL_CLAIM_ITEMS = [[1, 1], [2, 5], [3, 2]]
KILL_CLAIMED_TABLE = {1: 2, 4: 7}
KILL_ORIGINAL_TABLE = {1: 3, 2: 5, 3: 2, 4: 7}


class CheckCollector:
    def __init__(self, branch):
        self.branch = branch
        self.rows = []

    def __call__(self, name, passed, detail=None):
        self.rows.append(dict(name=name, passed=bool(passed), detail=detail))
        if not passed:
            raise ScenarioFailure(f'{self.branch}: {name} failed: {detail!r}')
        return True


def _small_seed(peer):
    table = dict(KILL_ORIGINAL_TABLE)
    answer = peer.call('apply', expected=0, changes=[[k, c] for k, c in sorted(table.items())])
    assert answer['version'] == 1, answer
    return table


def _assert_table(peer, table, version, label, check, *, batch_id=None, batch_version=None):
    pinned = peer.call('pin')
    try:
        check(f'{label}: pin version {version}', pinned['version'] == version, pinned)
        verify_table(peer, pinned['handle'], table, version, label)
    finally:
        peer.call('release', handle=pinned['handle'])
    viewed = peer.call('batch')['batch']
    if batch_id is None:
        check(f'{label}: no pending batch', viewed is None, viewed)
    else:
        check(f'{label}: pending batch {batch_id[:8]} preserved',
              viewed is not None and viewed['id'] == batch_id
              and (batch_version is None or viewed['version'] == batch_version)
              and viewed['items'] == KILL_CLAIM_ITEMS, viewed)


def _barrier_kill(svc, peer, request, check, label):
    send(peer.sock, request)
    wait_until(lambda: (svc.home / 'barrier').exists(), 10)
    time.sleep(0.05)  # settle at the exact hook point before the kill
    status = svc.reap(9, 10)
    check(f'{label}: service killed by SIGKILL', status == -9, status)
    try:
        peer.sock.close()
    except OSError:
        pass


def _branch_c1(home):
    """Claim killed before durable root publication: no effect, re-claim works."""
    branch = Path(home) / 'c1-claim-before-root'
    branch.mkdir(parents=True, exist_ok=True)
    data = branch / 'data'
    check = CheckCollector('c1')
    svc = Service(branch / 'svc1', data, phase='claim_before_root')
    peer = None
    bid_reclaim = {}
    try:
        peer = Peer(svc.ready())
        _small_seed(peer)
        (svc.home / 'arm').touch()
        root_before = (data / 'ROOT').stat().st_size
        _barrier_kill(svc, peer, dict(op='claim', expected=1, start=2, count=8), check, 'c1')
        check('c1: authoritative ROOT still the 76-byte v1 record at kill',
              (data / 'ROOT').stat().st_size == 76 == root_before,
              (data / 'ROOT').stat().st_size)
        check('c1: abandoned ROOT.tmp present at kill', (data / 'ROOT.tmp').exists())

        svc2 = Service(branch / 'svc2', data)
        peer2 = Peer(svc2.ready())
        try:
            check('c1: restart version still 1', peer2.call('status')['version'] == 1)
            check('c1: no batch after pre-root kill', peer2.call('batch')['batch'] is None)
            _assert_table(peer2, KILL_ORIGINAL_TABLE, 1, 'c1-recovery', check)
            again = peer2.call('claim', expected=1, start=2, count=8)
            check('c1: claim re-issued after restart succeeds at v2',
                  again['version'] == 2 and again['items'] == KILL_CLAIM_ITEMS, again)
            bid_reclaim['id'] = again['batch']
            write = peer2.call('apply', expected=2, changes=[[9, 1]])
            check('c1: ordinary write -> v3', write['version'] == 3, write)
            _assert_table(peer2, {1: 2, 4: 7, 9: 1}, 3, 'c1-after-write', check,
                          batch_id=bid_reclaim['id'], batch_version=2)
        finally:
            peer2.sock.close()
        check('c1: restarted service exits gracefully', svc2.reap(15, 10) == 0)

        svc3 = Service(branch / 'svc3', data)
        peer3 = Peer(svc3.ready())
        try:
            check('c1: second restart version 3', peer3.call('status')['version'] == 3)
            _assert_table(peer3, {1: 2, 4: 7, 9: 1}, 3, 'c1-final', check,
                          batch_id=bid_reclaim['id'], batch_version=2)
        finally:
            peer3.sock.close()
        check('c1: second restart service exits gracefully', svc3.reap(15, 10) == 0)
    finally:
        if peer is not None:
            peer.sock.close()
        if svc.status is None:
            svc.reap(9, 5)
    return dict(branch='c1-claim-before-root', phase='claim_before_root',
                checks=check.rows, ok=all(r['passed'] for r in check.rows))


def _branch_c2(home):
    """Claim killed after durable publication, reply undelivered: batch survives,
    a replacement connection returns it."""
    branch = Path(home) / 'c2-claim-durable-no-reply'
    branch.mkdir(parents=True, exist_ok=True)
    data = branch / 'data'
    check = CheckCollector('c2')
    svc = Service(branch / 'svc1', data, phase='claim_durable')
    peer = None
    ctx = {}
    try:
        peer = Peer(svc.ready())
        _small_seed(peer)
        (svc.home / 'arm').touch()
        _barrier_kill(svc, peer, dict(op='claim', expected=1, start=2, count=8), check, 'c2')
        check('c2: ROOT carries the batch trailer at kill',
              (data / 'ROOT').stat().st_size > 76
              and (data / 'ROOT').read_bytes()[76:80] == b'RMB1',
              (data / 'ROOT').stat().st_size)
        check('c2: ROOT.tmp already published away', not (data / 'ROOT.tmp').exists())

        svc2 = Service(branch / 'svc2', data)
        peer2 = Peer(svc2.ready())
        try:
            check('c2: restart version 2', peer2.call('status')['version'] == 2)
            viewed = peer2.call('batch')['batch']
            check('c2: durable batch id/version/items survive',
                  viewed is not None and viewed['version'] == 2
                  and viewed['items'] == KILL_CLAIM_ITEMS, viewed)
            ctx['bid'] = viewed['id']
            _assert_table(peer2, KILL_CLAIMED_TABLE, 2, 'c2-recovery', check,
                          batch_id=ctx['bid'], batch_version=2)
            returned = peer2.call('return', batch=ctx['bid'])
            check('c2: replacement connection returns batch -> v3',
                  returned['version'] == 3, returned)
            check('c2: returned id cannot return again',
                  expect_error(peer2, 'return', batch=ctx['bid']) == 'unknown_batch')
            check('c2: returned id cannot settle',
                  expect_error(peer2, 'settle', batch=ctx['bid']) == 'unknown_batch')
            write = peer2.call('apply', expected=3, changes=[[5, 4]])
            check('c2: ordinary write -> v4', write['version'] == 4, write)
            _assert_table(peer2, {**KILL_ORIGINAL_TABLE, 5: 4}, 4, 'c2-after-write', check)
        finally:
            peer2.sock.close()
        check('c2: restarted service exits gracefully', svc2.reap(15, 10) == 0)

        svc3 = Service(branch / 'svc3', data)
        peer3 = Peer(svc3.ready())
        try:
            check('c2: second restart version 4', peer3.call('status')['version'] == 4)
            check('c2: batch stays cleared', peer3.call('batch')['batch'] is None)
            _assert_table(peer3, {**KILL_ORIGINAL_TABLE, 5: 4}, 4, 'c2-final', check)
        finally:
            peer3.sock.close()
        check('c2: second restart service exits gracefully', svc3.reap(15, 10) == 0)
    finally:
        if peer is not None:
            peer.sock.close()
        if svc.status is None:
            svc.reap(9, 5)
    return dict(branch='c2-claim-durable-no-reply', phase='claim_durable',
                checks=check.rows, ok=all(r['passed'] for r in check.rows))


def _branch_c3(home):
    """Return killed before durable publication: the original batch remains and
    the same id retries successfully."""
    branch = Path(home) / 'c3-return-before-root'
    branch.mkdir(parents=True, exist_ok=True)
    data = branch / 'data'
    check = CheckCollector('c3')
    svc = Service(branch / 'svc1', data, phase='return_before_root')
    peer = None
    ctx = {}
    try:
        peer = Peer(svc.ready())
        _small_seed(peer)
        claim = peer.call('claim', expected=1, start=2, count=8)
        check('c3: setup claim -> v2', claim['version'] == 2
              and claim['items'] == KILL_CLAIM_ITEMS, claim)
        ctx['bid'] = claim['batch']
        (svc.home / 'arm').touch()
        _barrier_kill(svc, peer, dict(op='return', batch=ctx['bid']), check, 'c3')
        check('c3: ROOT still carries the claim batch at kill',
              (data / 'ROOT').stat().st_size > 76
              and (data / 'ROOT').read_bytes()[76:80] == b'RMB1')
        check('c3: return candidate ROOT.tmp present at kill', (data / 'ROOT.tmp').exists())

        svc2 = Service(branch / 'svc2', data)
        peer2 = Peer(svc2.ready())
        try:
            check('c3: restart still at claim version 2',
                  peer2.call('status')['version'] == 2)
            viewed = peer2.call('batch')['batch']
            check('c3: original batch pending with same id/items',
                  viewed is not None and viewed['id'] == ctx['bid']
                  and viewed['version'] == 2 and viewed['items'] == KILL_CLAIM_ITEMS, viewed)
            _assert_table(peer2, KILL_CLAIMED_TABLE, 2, 'c3-recovery', check,
                          batch_id=ctx['bid'], batch_version=2)
            retried = peer2.call('return', batch=ctx['bid'])
            check('c3: same-id retry return -> v3', retried['version'] == 3, retried)
            check('c3: batch cleared by retry', peer2.call('batch')['batch'] is None)
            write = peer2.call('apply', expected=3, changes=[[6, 2]])
            check('c3: ordinary write -> v4', write['version'] == 4, write)
            _assert_table(peer2, {**KILL_ORIGINAL_TABLE, 6: 2}, 4, 'c3-after-write', check)
        finally:
            peer2.sock.close()
        check('c3: restarted service exits gracefully', svc2.reap(15, 10) == 0)

        svc3 = Service(branch / 'svc3', data)
        peer3 = Peer(svc3.ready())
        try:
            check('c3: second restart version 4', peer3.call('status')['version'] == 4)
            check('c3: batch stays cleared', peer3.call('batch')['batch'] is None)
            _assert_table(peer3, {**KILL_ORIGINAL_TABLE, 6: 2}, 4, 'c3-final', check)
        finally:
            peer3.sock.close()
        check('c3: second restart service exits gracefully', svc3.reap(15, 10) == 0)
    finally:
        if peer is not None:
            peer.sock.close()
        if svc.status is None:
            svc.reap(9, 5)
    return dict(branch='c3-return-before-root', phase='return_before_root',
                checks=check.rows, ok=all(r['passed'] for r in check.rows))


def _branch_c4(home):
    """Return killed after durable publication: the return is effective and can
    never be applied twice; stale id is rejected; a write and restart verify."""
    branch = Path(home) / 'c4-return-durable-no-reply'
    branch.mkdir(parents=True, exist_ok=True)
    data = branch / 'data'
    check = CheckCollector('c4')
    svc = Service(branch / 'svc1', data, phase='return_durable')
    peer = None
    ctx = {}
    try:
        peer = Peer(svc.ready())
        _small_seed(peer)
        claim = peer.call('claim', expected=1, start=2, count=8)
        ctx['bid'] = claim['batch']
        (svc.home / 'arm').touch()
        _barrier_kill(svc, peer, dict(op='return', batch=ctx['bid']), check, 'c4')
        check('c4: ROOT back to 76 bytes (batch cleared) at kill',
              (data / 'ROOT').stat().st_size == 76,
              (data / 'ROOT').stat().st_size)
        check('c4: ROOT.tmp published away', not (data / 'ROOT.tmp').exists())

        svc2 = Service(branch / 'svc2', data)
        peer2 = Peer(svc2.ready())
        try:
            check('c4: restart at return version 3', peer2.call('status')['version'] == 3)
            check('c4: durable return cleared batch', peer2.call('batch')['batch'] is None)
            _assert_table(peer2, KILL_ORIGINAL_TABLE, 3, 'c4-recovery', check)
            check('c4: effective return cannot repeat via return',
                  expect_error(peer2, 'return', batch=ctx['bid']) == 'unknown_batch')
            check('c4: effective return id cannot settle',
                  expect_error(peer2, 'settle', batch=ctx['bid']) == 'unknown_batch')
            write = peer2.call('apply', expected=3, changes=[[7, 1]])
            check('c4: ordinary write -> v4', write['version'] == 4, write)
            _assert_table(peer2, {**KILL_ORIGINAL_TABLE, 7: 1}, 4, 'c4-after-write', check)
        finally:
            peer2.sock.close()
        check('c4: restarted service exits gracefully', svc2.reap(15, 10) == 0)

        svc3 = Service(branch / 'svc3', data)
        peer3 = Peer(svc3.ready())
        try:
            check('c4: second restart version 4', peer3.call('status')['version'] == 4)
            check('c4: batch stays cleared', peer3.call('batch')['batch'] is None)
            _assert_table(peer3, {**KILL_ORIGINAL_TABLE, 7: 1}, 4, 'c4-final', check)
        finally:
            peer3.sock.close()
        check('c4: second restart service exits gracefully', svc3.reap(15, 10) == 0)
    finally:
        if peer is not None:
            peer.sock.close()
        if svc.status is None:
            svc.reap(9, 5)
    return dict(branch='c4-return-durable-no-reply', phase='return_durable',
                checks=check.rows, ok=all(r['passed'] for r in check.rows))


def run_sigkill_regression(home):
    """All four real-process SIGKILL branches in independent directories."""
    home = Path(home)
    home.mkdir(parents=True, exist_ok=True)
    branches = [_branch_c1(home), _branch_c2(home), _branch_c3(home), _branch_c4(home)]
    return dict(branches=branches, ok=all(branch['ok'] for branch in branches))
