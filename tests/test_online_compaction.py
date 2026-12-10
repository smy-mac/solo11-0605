"""Acceptance for online compaction: ordinary batches stay durable while a
generation switch is prepared, readers keep old fixed views, and the switched
generation contains every confirmed batch.

The fixed input and the mixed load come from tests.workload (seed 20831).
"""
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path

from ranked_multiset_pages.service import receive, send
from ranked_multiset_pages.tree import LIMIT, LOW
from tests.support import Peer, compare, service, update, wait_until
from tests.workload import plan

BYTE_BUDGET = 2_359_296
SEED_VERSIONS = 65
WAVE = 0


def logical_bytes(directory):
    total = 0
    for path in Path(directory).iterdir():
        total += path.stat().st_size
    return total


class ByteWatcher(threading.Thread):
    """Samples the sum of managed-file logical lengths for the whole window,
    combining polling with a deterministic probe taken while ROOT.tmp exists.
    """

    def __init__(self, directory, probe, stop):
        super().__init__(daemon=True)
        self.directory = Path(directory)
        self.probe = Path(probe)
        self.stop = stop
        self.peak = 0

    def run(self):
        while not self.stop.is_set():
            try:
                peak = logical_bytes(self.directory)
            except (FileNotFoundError, NotADirectoryError):
                peak = self.peak
            try:
                peak = max(peak, int(self.probe.read_text()))
            except (FileNotFoundError, ValueError):
                pass
            if peak > self.peak:
                self.peak = peak
            time.sleep(.0005)


class OnlineCompactionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = plan()
        cls.batches = cls.spec['waves'][WAVE]['batches']
        cls.table65 = dict(cls.spec['initial'])
        cls.table69 = cls.table65.copy()
        for rows in cls.batches:
            update(cls.table69, rows)
        cls.moved = set()
        cls.inserted = set()
        for rows in cls.batches:
            for key, delta in rows:
                if delta < 0:
                    cls.moved.add(key)
                if delta > 0 and key not in cls.table65:
                    cls.inserted.add(key)
        cls.endpoints = [cls.spec['initial'][0][0], cls.spec['initial'][-1][0]]

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'

    def preload(self, peer):
        version = 0
        for start in range(0, len(self.spec['initial']), 32):
            answer = peer.call('apply', expected=version,
                               changes=self.spec['initial'][start:start+32])
            version += 1
            self.assertEqual(answer['version'], version)
        self.assertEqual(version, SEED_VERSIONS)
        status = peer.call('status')
        self.assertEqual((status['version'], status['generation'], status['keys']),
                         (65, 1, 2050))
        return version

    def check_table(self, peer, handle, table, version):
        # Two key endpoints and every key moved away or inserted by the four
        # batches, exercised through rank/select/neighbors and a cross-page scan.
        keys = set(self.endpoints) | self.moved | self.inserted
        for key in keys:
            rank = peer.call('rank', handle=handle, x=key)
            compare(rank, table, version, 'rank', {'x': key})
            compare(peer.call('neighbors', handle=handle, x=key),
                    table, version, 'neighbors', {'x': key})
            if key in table:
                first = rank['rank']
                compare(peer.call('select', handle=handle, i=first),
                        table, version, 'select', {'i': first})
        total = sum(table.values())
        for index in (0, total//2, total-1):
            compare(peer.call('select', handle=handle, i=index),
                    table, version, 'select', {'i': index})
        # Cross-page scan over the full key range, paginated with a small limit.
        lo, hi = LOW, LIMIT
        rows, after, pages = [], None, 0
        while True:
            params = {'lo': lo, 'hi': hi, 'limit': 31}
            if after is not None:
                params['after'] = after
            answer = peer.call('scan', handle=handle, **params)
            compare(answer, table, version, 'scan', params)
            rows.extend(answer['items'])
            pages += 1
            if not answer['has_more']:
                break
            after = answer['after']
        self.assertGreater(pages, 1)
        expected_rows = sorted(table.items())
        self.assertEqual(len(rows), len(expected_rows))
        for got, want in zip(rows, expected_rows):
            self.assertEqual(got, list(want))

    def run_round(self, home, data):
        home.mkdir()
        stop = threading.Event()
        service_home = home/'service'
        watcher = ByteWatcher(data, service_home/'peak-probe', stop)
        with service(service_home, data, 'compact_prepared') as process:
            port = process.ready()
            watcher.start()
            with Peer(port) as maintenance, Peer(port) as writer, Peer(port) as reader:
                version = self.preload(writer)
                old = reader.call('pin')
                self.assertEqual((old['version'], old['total']), (65, sum(self.table65.values())))
                old_handle = old['handle']

                (process.home/'arm').touch()
                compact_answer = []
                compact_thread = threading.Thread(
                    target=lambda: compact_answer.append(maintenance.raw('compact')),
                    name='maintenance')
                compact_thread.start()
                # Hold the compaction in its preparation phase; the generation
                # has not switched and no new generation is published.
                wait_until((process.home/'barrier').exists, 15)
                try:
                    # A second compaction is refused as busy and cannot cancel
                    # the task already in flight.
                    self.assertEqual(writer.raw('compact')['error'], 'busy')

                    # The four wave-0 batches are confirmed durably while the
                    # compaction is stalled, each chained on the prior version.
                    expected = version
                    for rows in self.batches:
                        answer = writer.call('apply', expected=expected, changes=rows)
                        expected += 1
                        self.assertEqual(answer['version'], expected)
                        status = writer.call('status')
                        self.assertEqual(status['generation'], 1)
                    self.assertEqual(expected, 69)

                    # The reader pinned at 65 still answers at 65.
                    compare(reader.call('rank', handle=old_handle, x=0),
                            self.table65, 65, 'rank', {'x': 0})
                    # A freshly pinned view sees the confirmed writes.
                    fresh = writer.call('pin')
                    self.assertEqual((fresh['version'], fresh['total']),
                                     (69, sum(self.table69.values())))
                    self.check_table(writer, fresh['handle'], self.table69, 69)
                    writer.call('release', handle=fresh['handle'])
                    # Status still reports the original generation at this point.
                    self.assertEqual(writer.call('status')['generation'], 1)
                finally:
                    (process.home/'resume').touch()
                compact_thread.join(20)
                self.assertEqual(len(compact_answer), 1)
                answer = compact_answer[0]
                self.assertTrue(answer.pop('ok'), answer)
                self.assertEqual(answer, {'version': 69, 'generation': 2})

                # The switched generation serves version 69 through a new view.
                switched = writer.call('pin')
                self.assertEqual((switched['version'], switched['total']),
                                 (69, sum(self.table69.values())))
                self.check_table(writer, switched['handle'], self.table69, 69)
                writer.call('release', handle=switched['handle'])
                # The old fixed view remains valid until released.
                compare(reader.call('select', handle=old_handle, i=10),
                        self.table65, 65, 'select', {'i': 10})
                status = writer.call('status')
                self.assertEqual((status['generation'], status['version']), (2, 69))
                self.assertGreater(status['pending_bytes'], 0)

                # Release the last old-generation reference; the pending old
                # generation is gone and the directory actually shrinks.
                before = logical_bytes(data)
                reader.call('release', handle=old_handle)
                wait_until(lambda: writer.call('status')['pending_bytes'] == 0, 10)
                after = logical_bytes(data)
                self.assertLess(after, before)
                self.assertEqual(sorted(p.name for p in data.iterdir()),
                                 ['ROOT', 'g2.pages', 'g2.wal'])

                # One more batch lands at version 70 and reads back.
                next_batch = self.spec['waves'][1]['batches'][0]
                table70 = self.table69.copy()
                update(table70, next_batch)
                answer = writer.call('apply', expected=69, changes=next_batch)
                self.assertEqual(answer['version'], 70)
                view70 = writer.call('pin')
                self.assertEqual(view70['version'], 70)
                self.check_table(writer, view70['handle'], table70, 70)
                writer.call('release', handle=view70['handle'])
                stop.set()
                watcher.join(2)
                self.assertLessEqual(watcher.peak, BYTE_BUDGET)
                return watcher.peak, dict(version=70, table=table70)

    def test_in_flight_old_query_finishes_across_switch(self):
        # A query already running on the version-65 view must complete normally
        # even though a generation switch happens while it is suspended.
        with service(self.home/'live', self.data, 'read') as process:
            port = process.ready()
            with Peer(port) as writer, Peer(port) as reader, Peer(port) as other:
                version = self.preload(writer)
                self.assertEqual(version, 65)
                handle = reader.call('pin')['handle']
                total65 = sum(self.table65.values())

                # Arm the read barrier, then start a query that blocks mid-tree.
                (process.home/'arm').touch()
                answers = []
                query_thread = threading.Thread(
                    target=lambda: answers.append(
                        reader.raw('select', handle=handle, i=total65//2)))
                query_thread.start()
                wait_until((process.home/'barrier').exists, 15)

                # A full compaction switches generations while the query is held.
                compact = other.call('compact')
                self.assertEqual(compact, {'version': 65, 'generation': 2})
                self.assertEqual(other.call('status')['generation'], 2)

                # Release the suspended query; it must finish against the old
                # generation, which is retained by the pinned view.
                (process.home/'resume').touch()
                query_thread.join(15)
                self.assertEqual(len(answers), 1)
                answer = answers[0]
                self.assertTrue(answer.pop('ok'), answer)
                compare(answer, self.table65, 65, 'select', {'i': total65//2})

                # A follow-up query on the same old view still works.
                compare(reader.call('rank', handle=handle, x=0),
                        self.table65, 65, 'rank', {'x': 0})
                reader.call('release', handle=handle)

    def test_one_warmup_and_three_measured_rounds(self):
        peaks = []
        for round_index in range(4):
            with self.subTest(round=round_index):
                peak, state = self.run_round(
                    self.home/f'r{round_index}', self.home/f'data{round_index}')
                peaks.append(peak)
        # One warmup plus three formal measurements, all under the byte cap.
        self.assertEqual(len(peaks), 4)
        for round_index, peak in enumerate(peaks):
            self.assertLessEqual(peak, BYTE_BUDGET, round_index)


class SigkillRecoveryTests(unittest.TestCase):
    """Hard-kill the real service process at two compaction boundaries."""

    @classmethod
    def setUpClass(cls):
        cls.spec = plan()
        cls.batches = cls.spec['waves'][WAVE]['batches']
        cls.table65 = dict(cls.spec['initial'])
        cls.table69 = cls.table65.copy()
        for rows in cls.batches:
            update(cls.table69, rows)
        cls.table70 = cls.table69.copy()
        cls.next_batch = cls.spec['waves'][1]['batches'][0]
        update(cls.table70, cls.next_batch)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'

    def _preload_and_confirm_four(self, port):
        with Peer(port) as writer:
            version = 0
            for start in range(0, len(self.spec['initial']), 32):
                answer = writer.call('apply', expected=version,
                                     changes=self.spec['initial'][start:start+32])
                version = answer['version']
            self.assertEqual(version, 65)
            for rows in self.batches:
                answer = writer.call('apply', expected=version, changes=rows)
                version = answer['version']
            self.assertEqual(version, 69)

    def _verify_version(self, peer, table, version):
        pinned = peer.call('pin')
        self.assertEqual((pinned['version'], pinned['total']),
                         (version, sum(table.values())))
        handle = pinned['handle']
        total = sum(table.values())
        compare(peer.call('rank', handle=handle, x=0), table, version, 'rank', {'x': 0})
        compare(peer.call('select', handle=handle, i=total//2),
                table, version, 'select', {'i': total//2})
        compare(peer.call('neighbors', handle=handle, x=0),
                table, version, 'neighbors', {'x': 0})
        peer.call('release', handle=handle)

    def _crash_at(self, phase):
        """Confirm four batches, start compact, kill at the given boundary."""
        with service(self.home/f'{phase}-first', self.data, phase) as first:
            port = first.ready()
            self._preload_and_confirm_four(port)
            with Peer(port) as maintenance:
                (first.home/'arm').touch()
                send(maintenance.sock, {'op': 'compact'})
                wait_until((first.home/'barrier').exists, 15)
                self.assertEqual(first.reap(signal.SIGKILL), -signal.SIGKILL)

    def _recover_and_continue(self, label, generation):
        # A formal restart reopens the existing directory and recovers the
        # complete version 69 in the expected physical generation.
        with service(self.home/f'{label}-restart', self.data) as restarted:
            with Peer(restarted.ready()) as peer:
                status = peer.call('status')
                self.assertEqual((status['version'], status['generation']), (69, generation))
                self._verify_version(peer, self.table69, 69)
                # Continue with the next batch and read back version 70.
                answer = peer.call('apply', expected=69, changes=self.next_batch)
                self.assertEqual(answer['version'], 70)
                self._verify_version(peer, self.table70, 70)
        # A second restart still presents version 70 and the same generation.
        with service(self.home/f'{label}-again', self.data) as again:
            with Peer(again.ready()) as peer:
                status = peer.call('status')
                self.assertEqual((status['version'], status['generation']), (70, generation))
                self._verify_version(peer, self.table70, 70)
                self.assertFalse((self.data/'ROOT.tmp').exists())

    def test_kill_before_durable_switch_recovers_in_old_generation(self):
        # Four batches confirmed, compaction not yet durably switched.
        self._crash_at('compact_before_root')
        self._recover_and_continue('oldgen', 1)

    def test_kill_after_durable_switch_recovers_in_new_generation(self):
        # The switch is durable but the maintenance client never got a reply.
        self._crash_at('compact_durable')
        self._recover_and_continue('newgen', 2)


if __name__ == '__main__':
    unittest.main()
