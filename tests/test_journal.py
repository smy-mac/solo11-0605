"""Incremental batch journal: paging, resync, durability and the eight-batch window."""
import os
from pathlib import Path
import signal
import tempfile
import unittest

from ranked_multiset_pages import Engine, Error
from ranked_multiset_pages.service import send
from ranked_multiset_pages.store import (BATCH_NAME, BATCH_TMP, JOURNAL_KEEP, journal_decode,
                                         journal_encode)
from tests.storage_transport import StoragePeer
from tests.support import Peer, service, update, wait_until


class JournalEngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)

    def test_empty_directory_starts_at_version_zero(self):
        with Engine(self.path) as e:
            out = e.journal({'after': 0, 'limit': 8})
            self.assertEqual(out, dict(resync=False, resume_from=0, latest_version=0,
                                       batches=[], has_more=False))
            self.assertEqual(e.status()['resume_from'], 0)
        names = set(os.listdir(self.path))
        self.assertIn(BATCH_NAME, names)
        self.assertEqual(journal_decode((self.path/BATCH_NAME).read_bytes()), [])

    def test_paging_order_and_cursor_semantics(self):
        with Engine(self.path) as e:
            applied = {}
            batches = []
            for version in range(1, 11):
                rows = [[version, 1], [version-1, -1]] if version > 1 else [[1, 2]]
                e.apply(version-1, rows)
                update(applied, rows)
                batches.append(rows)
            # Window keeps the most recent eight batches: versions 3..10.
            out = e.journal({'after': 2, 'limit': 8})
            self.assertEqual([b['version'] for b in out['batches']], [3, 4, 5, 6, 7, 8, 9, 10])
            self.assertTrue(e.journal({'after': 0, 'limit': 8})['resync'])
            self.assertEqual((out['resume_from'], out['latest_version'], out['has_more']),
                             (2, 10, False))
            # Page size three from version 7.
            out = e.journal({'after': 7, 'limit': 3})
            self.assertEqual([b['version'] for b in out['batches']], [8, 9, 10])
            self.assertFalse(out['has_more'])
            page = e.journal({'after': 7, 'limit': 1})
            self.assertEqual([b['version'] for b in page['batches']], [8])
            self.assertTrue(page['has_more'])
            # Original change order and signed deltas survive.
            self.assertEqual(page['batches'][0]['changes'], batches[7])
            # Caught up: successful empty page.
            caught = e.journal({'after': 10, 'limit': 8})
            self.assertEqual(caught['batches'], [])
            self.assertFalse(caught['has_more'])
            self.assertFalse(caught['resync'])
            # Cursor before the durable window: explicit resync, no partial history.
            behind = e.journal({'after': 1, 'limit': 8})
            self.assertTrue(behind['resync'])
            self.assertEqual(behind['batches'], [])
            self.assertEqual((behind['resume_from'], behind['latest_version']), (2, 10))
            self.assertTrue(e.journal({'after': 1, 'limit': 1})['resync'])
            # The boundary cursor itself is still servable (returns the whole window).
            edge = e.journal({'after': 2, 'limit': 8})
            self.assertFalse(edge['resync'])
            self.assertEqual([b['version'] for b in edge['batches']],
                             [3, 4, 5, 6, 7, 8, 9, 10])
            # Future and illegal parameters are errors, not resyncs.
            for request in ({'after': 11, 'limit': 8}, {'after': 0, 'limit': 0},
                            {'after': 0, 'limit': 9}, {'after': -1, 'limit': 8},
                            {'after': 0}, {'after': 0, 'limit': 1.5}):
                with self.subTest(request=request):
                    with self.assertRaises(Error):
                        e.journal(request)

    def test_window_is_exactly_eight_batches_through_compactions(self):
        with Engine(self.path) as e:
            for version in range(1, 21):
                e.apply(version-1, [[100+version, 2], [100+version-1, -2]] if version > 1
                        else [[101, 2]])
            self.assertEqual(e.status()['resume_from'], 12)
            e.compact()
            e.compact()
            # Reconnections, compactions and restarts never extend or shrink the window.
            self.assertEqual([b['version'] for b in
                              e.journal({'after': 12, 'limit': 8})['batches']],
                             list(range(13, 21)))
            e.apply(20, [[999, 1]])
            self.assertEqual([b['version'] for b in
                              e.journal({'after': 13, 'limit': 8})['batches']],
                             list(range(14, 22)))
            self.assertEqual(e.status()['resume_from'], 13)
        with Engine(self.path) as reopened:
            self.assertEqual(reopened.status()['resume_from'], 13)
            self.assertEqual([b['version'] for b in
                              reopened.journal({'after': 13, 'limit': 8})['batches']],
                             list(range(14, 22)))

    def test_legal_offset_batch_is_published(self):
        with Engine(self.path) as e:
            e.apply(0, [[5, 3]])
            self.assertEqual(e.apply(1, [[5, -3], [5, 3]])['version'], 2)
            out = e.journal({'after': 0, 'limit': 8})
            self.assertEqual([b['version'] for b in out['batches']], [1, 2])
            self.assertEqual(out['batches'][1]['changes'], [[5, -3], [5, 3]])

    def test_rejected_writes_never_appear(self):
        with Engine(self.path) as e:
            e.apply(0, [[7, 4]])
            for request in ((1, [[7, -9]]), (0, [[8, 1]]), (1, [[7, 0]])):
                with self.assertRaises(Error):
                    e.apply(*request)
            out = e.journal({'after': 0, 'limit': 8})
            self.assertEqual([b['version'] for b in out['batches']], [1])
            self.assertEqual(e.status()['version'], 1)

    def test_legacy_directory_without_batch_file_opens(self):
        with Engine(self.path) as e:
            for version in range(1, 5):
                e.apply(version-1, [[version, 1]])
        (self.path/BATCH_NAME).unlink()
        with Engine(self.path) as e:
            # The window is rebuilt from the surviving committed WAL batches.
            out = e.journal({'after': 0, 'limit': 8})
            self.assertEqual([b['version'] for b in out['batches']], [1, 2, 3, 4])
            self.assertTrue((self.path/BATCH_NAME).exists())
            e.apply(4, [[40, 2]])
            self.assertEqual(e.journal({'after': 4, 'limit': 8})['batches'][0]['version'], 5)

    def test_stale_journal_after_crash_is_rebuilt(self):
        with Engine(self.path) as e:
            for version in range(1, 4):
                e.apply(version-1, [[version, 1]])
        # Rewind BATCH to an older prefix while ROOT and WAL stay at version 3.
        (self.path/BATCH_NAME).write_bytes(journal_encode(
            journal_decode((self.path/BATCH_NAME).read_bytes())[:1]))
        with Engine(self.path) as e:
            self.assertEqual([b['version'] for b in
                              e.journal({'after': 0, 'limit': 8})['batches']], [1, 2, 3])

    def test_corrupt_journal_refuses_ready_and_preserves_files(self):
        with Engine(self.path) as e:
            for version in range(1, 4):
                e.apply(version-1, [[version, 1]])
        path = self.path/BATCH_NAME
        raw = bytearray(path.read_bytes())
        raw[JOURNAL_KEEP] ^= 1
        path.write_bytes(bytes(raw))
        snapshot = {p.name: p.read_bytes() for p in self.path.iterdir()}
        with self.assertRaises(Exception):
            Engine(self.path)
        self.assertEqual({p.name: p.read_bytes() for p in self.path.iterdir()}, snapshot)
        self.assertNotIn(BATCH_TMP, {p.name for p in self.path.iterdir()})

    def test_abandoned_temp_journal_is_cleaned_up(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 1]])
        (self.path/BATCH_TMP).write_bytes(b'abandoned')
        with Engine(self.path) as e:
            self.assertEqual(e.status()['version'], 1)
        self.assertFalse((self.path/BATCH_TMP).exists())

    def test_largest_reply_fits_the_frame_limit(self):
        import json
        from ranked_multiset_pages.service import FRAME_LIMIT
        with Engine(self.path) as e:
            for version in range(1, 10):
                e.apply(version-1, [[(1 << 62)+k, 123456789] for k in range(32)])
            out = e.journal({'after': e.status()['resume_from'], 'limit': 8})
            self.assertEqual(len(out['batches']), 8)
            wire = json.dumps(out, ensure_ascii=True, allow_nan=False,
                              separators=(',', ':')).encode('ascii')
            self.assertLessEqual(len(wire), FRAME_LIMIT)


class JournalServiceTests(unittest.TestCase):
    storage_only = False

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'

    def peer(self, port):
        return StoragePeer(port) if self.storage_only else Peer(port)

    def start(self, name, data, phase=None):
        return service(self.home/name, data, phase, storage_only=self.storage_only)

    def test_journal_over_transport_and_reconnect_resume(self):
        with self.start('svc', self.data) as process:
            with self.peer(process.ready()) as peer:
                for version in range(1, 6):
                    peer.call('apply', expected=version-1, changes=[[version, 2]])
            with self.peer(process.ready()) as fresh:
                out = fresh.call('journal', after=2, limit=2)
                self.assertEqual([b['version'] for b in out['batches']], [3, 4])
                self.assertTrue(out['has_more'])
                self.assertEqual((out['resume_from'], out['latest_version']), (0, 5))
                self.assertEqual(fresh.call('journal', after=5, limit=8)['batches'], [])
                self.assertEqual(fresh.raw('journal', after=6, limit=8)['error'],
                                 'future_version')
                self.assertEqual(fresh.raw('journal', after=0, limit=0)['error'],
                                 'invalid_integer')
                self.assertEqual(fresh.raw('journal', after=0, limit=9)['error'],
                                 'invalid_integer')

    def _kill_at_boundary(self, phase):
        data = self.home/phase
        with self.start(phase+'-first', data, phase+'_before_root') as first:
            with self.peer(first.ready()) as peer:
                peer.call('apply', expected=0, changes=[[1, 4]])
                request = ({'op': 'compact'} if phase == 'compact'
                           else {'op': 'apply', 'expected': 1, 'changes': [[2, 3]]})
                (first.home/'arm').touch()
                if self.storage_only:
                    peer.pending(request)
                else:
                    send(peer.sock, request)
                wait_until((first.home/'barrier').exists)
                self.assertEqual(first.reap(signal.SIGKILL), -signal.SIGKILL)
        with self.start(phase+'-restart', data) as restarted:
            with self.peer(restarted.ready()) as peer:
                status = peer.call('status')
                if phase == 'apply':
                    self.assertEqual(status['version'], 1)
                    versions = [b['version'] for b in
                                peer.call('journal', after=0, limit=8)['batches']]
                    self.assertEqual(versions, [1])
                else:
                    self.assertEqual(status['generation'], 1)
                # The recovered service accepts a new batch and the downstream
                # can read it back from the recovered position.
                nxt = status['version']+1
                peer.call('apply', expected=status['version'], changes=[[50, 1]])
                page = peer.call('journal', after=status['version'], limit=8)
                self.assertEqual([b['version'] for b in page['batches']], [nxt])
                self.assertEqual(page['batches'][0]['changes'], [[50, 1]])
        with self.start(phase+'-again', data) as again:
            with self.peer(again.ready()) as peer:
                page = peer.call('journal', after=status['version'], limit=8)
                self.assertEqual([b['version'] for b in page['batches']], [nxt])

    def test_sigkill_apply_before_root(self):
        self._kill_at_boundary('apply')

    def test_sigkill_compact_before_root(self):
        self._kill_at_boundary('compact')

    def _kill_after_durable(self, phase):
        data = self.home/(phase+'-durable')
        with self.start(phase+'-durable-first', data, phase+'_durable') as first:
            with self.peer(first.ready()) as peer:
                peer.call('apply', expected=0, changes=[[1, 4]])
                request = ({'op': 'compact'} if phase == 'compact'
                           else {'op': 'apply', 'expected': 1, 'changes': [[2, 3]]})
                (first.home/'arm').touch()
                if self.storage_only:
                    peer.pending(request)
                else:
                    send(peer.sock, request)
                # The commit is durable (journal, pages and ROOT all synced) but
                # no response has been delivered when the process is killed.
                wait_until((first.home/'barrier').exists)
                self.assertEqual(first.reap(signal.SIGKILL), -signal.SIGKILL)
        with self.start(phase+'-durable-restart', data) as restarted:
            with self.peer(restarted.ready()) as peer:
                status = peer.call('status')
                page = peer.call('journal', after=0, limit=8)
                if phase == 'apply':
                    # Durable ordinary batch: present in both the set and the
                    # increment stream, never one without the other.
                    self.assertEqual(status['version'], 2)
                    self.assertEqual([b['version'] for b in page['batches']], [1, 2])
                    compare_set = [[1, 4], [2, 3]]
                else:
                    # Durable compaction keeps the same logical version; the same
                    # batch is readable from the same position on both generations.
                    self.assertEqual(status['version'], 1)
                    self.assertEqual(status['generation'], 2)
                    self.assertEqual([b['version'] for b in page['batches']], [1])
                    compare_set = [[1, 4]]
                scanned = peer.call('scan', handle=peer.call('pin')['handle'], limit=128)
                self.assertEqual(scanned['items'], compare_set)
                # Every recovery branch accepts another batch, readable from the
                # recovered position.
                nxt = status['version']+1
                peer.call('apply', expected=status['version'], changes=[[60, 2]])
                again = peer.call('journal', after=status['version'], limit=8)
                self.assertEqual([b['version'] for b in again['batches']], [nxt])
        with self.start(phase+'-durable-again', data) as final:
            with self.peer(final.ready()) as peer:
                # A second restart re-reads the post-recovery batch identically.
                status = peer.call('status')
                page = peer.call('journal', after=status['version']-1, limit=8)
                self.assertEqual(page['batches'][-1]['changes'], [[60, 2]])
                self.assertEqual(page['latest_version'], status['version'])

    def test_sigkill_apply_after_durable(self):
        self._kill_after_durable('apply')

    def test_sigkill_compact_after_durable(self):
        self._kill_after_durable('compact')

    def test_rejected_writes_absent_after_restart(self):
        data = self.home/'rejected'
        with self.start('rejected-first', data) as first:
            with self.peer(first.ready()) as peer:
                peer.call('apply', expected=0, changes=[[1, 4]])
                for request in (
                        {'op': 'apply', 'expected': 1, 'changes': [[1, -9]]},
                        {'op': 'apply', 'expected': 0, 'changes': [[2, 1]]},
                        {'op': 'apply', 'expected': 1, 'changes': [[3, 0]]}):
                    if self.storage_only:
                        # Mailbox transport surfaces the rejection in the response.
                        self.assertFalse(peer.raw(**request)['ok'])
                    else:
                        self.assertFalse(peer.raw(**request)['ok'])
        with self.start('rejected-restart', data) as second:
            with self.peer(second.ready()) as peer:
                self.assertEqual(peer.call('status')['version'], 1)
                page = peer.call('journal', after=0, limit=8)
                self.assertEqual([b['version'] for b in page['batches']], [1])
                self.assertEqual(page['batches'][0]['changes'], [[1, 4]])

    def test_corrupt_batch_file_refuses_service_ready(self):
        data = self.home/'corrupt-batch'
        with self.start('corrupt-seed', data) as first:
            with self.peer(first.ready()) as peer:
                for version in range(1, 4):
                    peer.call('apply', expected=version-1, changes=[[version, 1]])
        path = data/BATCH_NAME
        raw = bytearray(path.read_bytes())
        raw[JOURNAL_KEEP] ^= 1
        path.write_bytes(bytes(raw))
        snapshot = {p.name: p.read_bytes() for p in data.iterdir()}
        with self.start('corrupt-reject', data) as process:
            self.assertEqual(process.reap(), 1)
        self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, snapshot)


class JournalStorageTests(JournalServiceTests):
    storage_only = True


if __name__ == '__main__':
    unittest.main()
