"""End-to-end incremental-consumer scenario over the seeded mixed workload.

The run follows the mandated interleave: incremental paging across a paused
compaction, a reconnect resume, a resync hint for a stranded consumer, a fixed
view held while later waves land, an independently rebuilt frequency table,
old-generation reclamation and a 4,000,000-byte directory ceiling measured
including every in-flight temporary file.
"""
from pathlib import Path
import tempfile
import threading
import time
import unittest

from tests.support import Peer, compare, service, update, wait_until
from tests.workload import plan

SPACE_LIMIT = 4_000_000


class ScenarioTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'
        self.spec = plan()
        self.peak = 0
        self.stop_watch = threading.Event()

    def watch_bytes(self):
        def sample():
            total = 0
            for entry in self.data.iterdir():
                total += entry.stat().st_size
            if total > self.peak:
                self.peak = total
        while not self.stop_watch.wait(.001):
            sample()
        sample()

    def consume(self, peer, cursor, page_size=3, stop=None):
        """Drive journal pages until `stop` version; return (cursor, last_reply, batches)."""
        seen = []
        out = None
        while True:
            out = peer.call('journal', after=cursor, limit=page_size)
            if out['resync']:
                return cursor, out, seen
            seen.extend(out['batches'])
            if seen:
                cursor = seen[-1]['version']
            if stop is not None and cursor >= stop:
                return cursor, out, seen
            if not out['has_more']:
                return cursor, out, seen

    def test_full_incremental_scenario(self):
        watcher = threading.Thread(target=self.watch_bytes, daemon=True)
        # Pause every compaction at the durable boundary until we release it.
        with service(self.home/'service', self.data, 'compact_before_root') as server:
            port = server.ready()
            watcher.start()
            with Peer(port) as writer, Peer(port) as old_peer, Peer(port) as fresh, \
                    Peer(port) as compactor:
                expected = {}
                version = 0
                for start in range(0, len(self.spec['initial']), 32):
                    rows = self.spec['initial'][start:start+32]
                    answer = writer.call('apply', expected=version, changes=rows)
                    version += 1
                    update(expected, rows)
                    self.assertEqual(answer['version'], version)
                self.assertEqual(version, 65)
                old_handle = old_peer.call('pin')['handle']

                waves = self.spec['waves']
                # Waves 1..3: plain writes, versions 66..77.
                for index in range(3):
                    for rows in waves[index]['batches']:
                        answer = writer.call('apply', expected=version, changes=rows)
                        version += 1
                        update(expected, rows)
                        self.assertEqual(answer['version'], version)
                self.assertEqual(version, 77)

                # Wave 4: four writes reach version 81, then a compaction is held
                # back at its publication boundary.
                for rows in waves[3]['batches']:
                    answer = writer.call('apply', expected=version, changes=rows)
                    version += 1
                    update(expected, rows)
                self.assertEqual(version, 81)
                (server.home/'arm').touch()
                thread = threading.Thread(target=lambda: compactor.raw('compact'), daemon=True)
                thread.start()
                wait_until((server.home/'barrier').exists)
                try:
                    # While publication is blocked: one request must complete
                    # before the compaction is allowed to resume. Batches,
                    # latest version and resume position share one state.
                    page = fresh.call('journal', after=73, limit=3)
                    self.assertEqual([b['version'] for b in page['batches']], [74, 75, 76])
                    self.assertEqual(page['latest_version'], 81)
                    self.assertEqual(page['resume_from'], 73)
                    self.assertFalse(page['resync'])
                    self.assertTrue(page['has_more'])
                finally:
                    (server.home/'resume').touch()
                    thread.join(10)
                self.assertFalse(thread.is_alive())
                # The stranded consumer gets the explicit resync hint.
                stranded = fresh.call('journal', after=65, limit=8)
                self.assertTrue(stranded['resync'])
                self.assertEqual(stranded['batches'], [])
                self.assertEqual(stranded['latest_version'], 81)

                # Reconnect after the compaction and resume from 76 up to 81.
                with Peer(port) as reconnected:
                    cursor, out, seen = self.consume(reconnected, 76, page_size=2, stop=81)
                    self.assertEqual(cursor, 81)
                    self.assertEqual([b['version'] for b in seen], [77, 78, 79, 80, 81])
                    self.assertEqual(out['latest_version'], 81)
                    # Still-stranded consumer keeps receiving the resync hint.
                    again = reconnected.call('journal', after=65, limit=8)
                    self.assertTrue(again['resync'])
                    self.assertEqual(again['resume_from'], out['resume_from'])

                # Pin the fixed version-81 view, then let waves 5 and 6 (82..89)
                # complete while the view is held.
                (server.home/'arm').unlink()
                view = fresh.call('pin')
                self.assertEqual(view['version'], 81)
                handle = view['handle']
                for index in (4, 5):
                    for rows in waves[index]['batches']:
                        answer = writer.call('apply', expected=version, changes=rows)
                        version += 1
                        update(expected, rows)
                        self.assertEqual(answer['version'], version)
                self.assertEqual(version, 89)
                # Page through the whole fixed view without advancing it.
                fixed_table = {}
                for start in range(0, len(self.spec['initial']), 32):
                    update(fixed_table, self.spec['initial'][start:start+32])
                for index in range(4):
                    for rows in waves[index]['batches']:
                        update(fixed_table, rows)
                scanned, after = [], None
                while True:
                    params = {'handle': handle, 'limit': 128}
                    if after is not None:
                        params['after'] = after
                    part = fresh.call('scan', **params)
                    scanned.extend(part['items'])
                    if not part['has_more']:
                        break
                    after = part['after']
                self.assertEqual(scanned, sorted(map(list, fixed_table.items())))

                # Rebuild an independent frequency table: start from the fixed
                # version-81 contents, apply only increments read from the journal,
                # then compare against the live version-89 set.
                rebuilt = dict(fixed_table)
                cursor, _, seen = self.consume(fresh, 81, page_size=4, stop=89)
                self.assertEqual(cursor, 89)
                self.assertEqual([b['version'] for b in seen], list(range(82, 90)))
                for batch in seen:
                    update(rebuilt, batch['changes'])
                live = fresh.call('pin')
                live_rows, after = [], None
                while True:
                    params = {'handle': live['handle'], 'limit': 128}
                    if after is not None:
                        params['after'] = after
                    part = fresh.call('scan', **params)
                    live_rows.extend(part['items'])
                    if not part['has_more']:
                        break
                    after = part['after']
                fresh.call('release', handle=live['handle'])
                self.assertEqual(sorted(map(list, rebuilt.items())), live_rows)

                # Waves 7 and 8 (90..97) cross the second compaction.
                for index in (6, 7):
                    for rows in waves[index]['batches']:
                        answer = writer.call('apply', expected=version, changes=rows)
                        version += 1
                        update(expected, rows)
                        self.assertEqual(answer['version'], version)
                    if waves[index]['compact']:
                        writer.call('compact')
                self.assertEqual(version, 97)
                cursor, _, seen = self.consume(fresh, 89, page_size=8, stop=97)
                self.assertEqual([b['version'] for b in seen], list(range(90, 98)))
                # Every original batch matches the workload specification, in order.
                expected_batches = waves[6]['batches'] + waves[7]['batches']
                self.assertEqual(len(seen), len(expected_batches))
                for batch, rows in zip(seen, expected_batches):
                    self.assertEqual(batch['changes'], rows)

                # The ancient version-65 view still returns the old answers.
                old_table = {}
                for start in range(0, len(self.spec['initial']), 32):
                    update(old_table, self.spec['initial'][start:start+32])
                compare(old_peer.call('rank', handle=old_handle, x=0), old_table, 65,
                        'rank', {'x': 0})
                compare(old_peer.call('scan', handle=old_handle, limit=128), old_table, 65,
                        'scan', {'limit': 128})
                status = writer.call('status')
                self.assertEqual(status['generation'], 3)
                self.assertGreater(status['pending_bytes'], 0)
                # Releasing every held view allows the old generations to be
                # reclaimed; a separately stored consumption position never
                # pins a generation.
                fresh.call('release', handle=handle)
                old_peer.call('release', handle=old_handle)
                # The writer's maintenance cycle reclaims unreferenced generations.
                deadline = time.monotonic()+8
                while writer.call('status')['pending_bytes']:
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(.1)
                final = writer.call('status')
                self.assertEqual(final['version'], 97)
                self.assertLessEqual(self.peak, SPACE_LIMIT)
                self.assertLessEqual(final['bytes_peak'], SPACE_LIMIT)
                self.assertGreater(final['bytes_peak'], 0)
        self.stop_watch.set()
        watcher.join(5)
        self.assertFalse(watcher.is_alive())
        self.assertLessEqual(self.peak, SPACE_LIMIT)


if __name__ == '__main__':
    unittest.main()
