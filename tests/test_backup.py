"""Online backup: engine semantics, protocol behaviour and crash recovery."""
import json
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
import unittest

from ranked_multiset_pages import Engine, Error
from ranked_multiset_pages.service import receive, send
from tests.storage_transport import StoragePeer
from tests.support import BackupPeer, Peer, compare, service, wait_until


class EngineBackupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.source = self.home/'source'
        self.target = self.home/'backup'

    def seed(self, engine):
        engine.apply(0, [[-(1 << 63), 3], [0, 5], [(1 << 63)-1, 2]])
        engine.apply(1, [[0, -2], [7, 4]])
        return {-(1 << 63): 3, 0: 3, (1 << 63)-1: 2, 7: 4}

    def test_backup_is_a_standalone_published_version(self):
        with Engine(self.source) as engine:
            table = self.seed(engine)
            self.assertEqual(engine.backup(str(self.target)), {'version': 2})
            # A later source version must not leak into the already published backup.
            engine.apply(2, [[99, 11]])
        with Engine(self.target) as backup:
            status = backup.status()
            self.assertEqual((status['version'], status['generation'], status['keys']),
                             (2, 1, 4))
            self.assertEqual(sorted(p.name for p in self.target.iterdir()),
                             ['ROOT', 'g1.pages', 'g1.wal'])
            owner = object()
            handle = backup.pin(owner)['handle']
            for op, params in [('rank', {'x': 1}), ('select', {'i': 0}),
                               ('select', {'i': 11}), ('neighbors', {'x': 0}),
                               ('scan', {'limit': 2})]:
                compare(json.loads(json.dumps(backup.read(owner, op,
                        dict(params, handle=handle)))), table, 2, op, params)

    def test_empty_source_backup_boots_as_fresh_database(self):
        empty = self.home/'empty'
        destination = self.home/'empty-backup'
        with Engine(empty) as engine:
            self.assertEqual(engine.backup(str(destination)), {'version': 0})
        with Engine(destination) as backup:
            self.assertEqual(backup.status()['version'], 0)
            self.assertEqual(backup.apply(0, [[1, 1]])['version'], 1)

    def test_existing_target_is_rejected_and_preserved(self):
        with Engine(self.source) as engine:
            engine.apply(0, [[1, 1]])
            self.target.mkdir()
            marker = self.target/'keepme'
            marker.write_text('contents')
            for _ in range(2):
                with self.assertRaisesRegex(Error, 'target_exists'):
                    engine.backup(str(self.target))
            self.assertEqual(marker.read_text(), 'contents')
            self.assertEqual(sorted(p.name for p in self.target.iterdir()), ['keepme'])
            self.assertEqual(list(self.home.glob('.rmp-backup-*')), [])

    def test_target_validation(self):
        with Engine(self.source) as engine:
            engine.apply(0, [[1, 1]])
            for bad in ('', 123, b'nope', 'x\0y'):
                with self.assertRaisesRegex(Error, 'invalid_target'):
                    engine.backup(bad)
            with self.assertRaisesRegex(Error, 'target_inside_source'):
                engine.backup(str(self.source/'child'))
            with self.assertRaisesRegex(Error, 'target_inside_source'):
                engine.backup(str(self.source))
            with self.assertRaisesRegex(Error, 'invalid_target'):
                engine.backup(str(self.home/'missing-parent'/'x'))
            # A symlink to a non-existent location is still an existing entry.
            link = self.home/'link'
            os.symlink(self.home/'nowhere', link)
            with self.assertRaisesRegex(Error, 'target_exists'):
                engine.backup(str(link))

    def test_cross_device_target_rejected(self):
        with Engine(self.source) as engine:
            engine.apply(0, [[1, 1]])
            import ranked_multiset_pages.store as store
            original = os.stat

            def fake_stat(path, *args, **kwargs):
                result = original(path, *args, **kwargs)
                if Path(path) == self.target.parent:
                    return os.stat_result((result.st_mode, result.st_ino, result.st_dev ^ 1,
                                           result.st_nlink, result.st_uid, result.st_gid,
                                           result.st_size, result.st_atime, result.st_mtime,
                                           result.st_ctime))
                return result

            store.os.stat = fake_stat
            try:
                with self.assertRaisesRegex(Error, 'cross_device_target'):
                    engine.backup(str(self.target))
            finally:
                store.os.stat = original
            self.assertFalse(self.target.exists())
            self.assertEqual(list(self.home.glob('.rmp-backup-*')), [])

    def test_failed_publication_removes_staging_and_releases_generation(self):
        def hook(phase):
            if phase == 'backup_before_root':
                raise OSError('injected publication failure')
        with Engine(self.source, hook=hook) as engine:
            engine.apply(0, [[1, 1]])
            with self.assertRaises(Error):
                engine.backup(str(self.target))
            self.assertFalse(self.target.exists())
            self.assertEqual(list(self.home.glob('.rmp-backup-*')), [])
            # The generation reference used by the backup is released, so the
            # engine closes cleanly and keeps serving afterwards.
            self.assertEqual(engine.apply(1, [[2, 1]])['version'], 2)
        with Engine(self.source) as reopened:
            self.assertEqual(reopened.status()['version'], 2)

    def test_workspace_guard_rejects_oversized_reachable_tree(self):
        # Lower the per-backup copy ceiling temporarily to exercise the 1024-page
        # workspace guard without materialising a pathological on-disk tree.
        import ranked_multiset_pages.store as store
        with Engine(self.source) as engine:
            engine.apply(0, [[k, 1] for k in range(32)])
            for batch in range(1, 12):
                engine.apply(batch, [[batch*100+k, 1] for k in range(32)])
            original = store.encode
            seen = set()

            def guarded(number, page):
                seen.add(number)
                if len(seen) > 4:
                    raise Error('backup_workspace')
                return original(number, page)

            store.encode = guarded
            try:
                with self.assertRaisesRegex(Error, 'backup_workspace'):
                    engine.backup(str(self.target))
            finally:
                store.encode = original
            self.assertFalse(self.target.exists())
            self.assertEqual(list(self.home.glob('.rmp-backup-*')), [])
            version = engine.root.version
            self.assertEqual(engine.apply(version, [[9000, 1]])['version'], version+1)
        with Engine(self.source) as reopened:
            self.assertEqual(reopened.status()['version'], version+1)

    def test_concurrent_backup_keeps_pinned_generation_reachable(self):
        with Engine(self.source) as engine:
            engine.apply(0, [[k, 1] for k in range(32)])
            engine.apply(1, [[k, 1] for k in range(32, 40)])
            owner = object()
            handle = engine.pin(owner)['handle']
            reached = threading.Event()

            def hook(phase):
                if phase == 'backup_before_root':
                    reached.set()
                    time.sleep(.15)

            engine.hook = hook
            outcome = {}

            def run_backup():
                outcome['result'] = engine.backup(str(self.target))

            thread = threading.Thread(target=run_backup)
            thread.start()
            self.assertTrue(reached.wait(5))
            # Compact while the backup is paused: the v1 generation is retained.
            engine.compact()
            engine.apply(2, [[1000, 1]])
            thread.join(5)
            self.assertEqual(outcome['result'], {'version': 2})
            # The old pinned view still answers correctly after the compaction.
            answer = engine.read(owner, 'rank', dict(handle=handle, x=500))
            self.assertEqual(answer['rank'], 40)
            engine.release(owner, handle)
        with Engine(self.target) as backup:
            self.assertEqual(backup.status()['version'], 2)


class ProtocolBackupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'
        self.target = self.home/'backup'

    def _backup_over_protocol(self, storage_only):
        peer_type = StoragePeer if storage_only else Peer
        with service(self.home/'service', self.data, storage_only=storage_only) as process:
            with peer_type(process.ready()) as peer:
                peer.call('apply', expected=0, changes=[[k, 1] for k in range(20)])
                answer = peer.raw('backup', target=str(self.target))
                self.assertEqual(answer, dict(ok=True, version=1))
                self.assertEqual(peer.raw('backup', target=str(self.target))['error'],
                                 'target_exists')
                bad = peer.raw('backup', target=1234)
                self.assertEqual(bad['error'], 'invalid_target')
        with service(self.home/'reopen', self.target) as reopened:
            with Peer(reopened.ready()) as peer:
                status = peer.call('status')
                self.assertEqual((status['version'], status['keys'], status['total']),
                                 (1, 20, 20))

    def test_backup_over_tcp(self):
        self._backup_over_protocol(False)

    def test_backup_over_storage_mailbox(self):
        self._backup_over_protocol(True)

    def test_writes_progress_while_backup_is_paused(self):
        with service(self.home/'service', self.data, 'backup_before_root') as process:
            port = process.ready()
            with Peer(port) as control:
                control.call('apply', expected=0,
                             changes=[[k, 1] for k in range(16)])
                reply = {}

                def run_backup():
                    with BackupPeer(port) as peer:
                        send(peer.sock, dict(op='backup', target=str(self.target)))
                        reply['answer'] = receive(peer.sock, 60)

                (process.home/'arm-backup').touch()
                thread = threading.Thread(target=run_backup)
                thread.start()
                wait_until((process.home/'backup-barrier').exists)
                self.assertFalse(self.target.exists())
                # Ordinary requests keep their normal deadlines during the pause.
                with Peer(port) as other:
                    for offset in range(3):
                        answer = other.call('apply', expected=1+offset,
                                            changes=[[100+offset, 2]])
                        self.assertEqual(answer['version'], 2+offset)
                    pinned = other.call('pin')
                    self.assertEqual(pinned['version'], 4)
                (process.home/'resume').touch()
                thread.join(10)
                self.assertEqual(reply['answer'], dict(ok=True, version=1))
                self.assertTrue(self.target.exists())

    def test_parallel_backups_use_independent_staging_and_versions(self):
        with service(self.home/'service', self.data) as process:
            port = process.ready()
            with Peer(port) as control:
                control.call('apply', expected=0, changes=[[k, 1] for k in range(16)])
                destinations = [self.home/f'backup-{index}' for index in range(3)]
                results = {}

                def run_backup(index, destination):
                    with BackupPeer(port) as peer:
                        results[index] = peer.raw('backup', target=str(destination))

                threads = [threading.Thread(target=run_backup, args=(i, dst))
                           for i, dst in enumerate(destinations)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(15)
                for index in range(3):
                    self.assertEqual(results[index], dict(ok=True, version=1))
                    self.assertTrue(destinations[index].exists())
                self.assertEqual(list(self.home.glob('.rmp-backup-*')), [])
        for destination in destinations:
            with service(self.home/f'open-{destination.name}', destination) as reopened:
                with Peer(reopened.ready()) as peer:
                    self.assertEqual(peer.call('status')['version'], 1)


class BackupCrashTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'
        self.target = self.home/'backup'

    def _seed(self, peer):
        peer.call('apply', expected=0, changes=[[k, k % 7 + 1] for k in range(32)])
        peer.call('apply', expected=1, changes=[[4096, 5], [-4096, 3]])

    def _crash(self, phase, storage_only):
        peer_type = StoragePeer if storage_only else Peer
        with service(self.home/f'{phase}-first', self.data, phase,
                     storage_only=storage_only) as process:
            endpoint = process.ready()
            with peer_type(endpoint) as peer:
                self._seed(peer)
                (process.home/'arm-backup').touch()
                if storage_only:
                    peer.pending({'op': 'backup', 'target': str(self.target)})
                else:
                    send(peer.sock, {'op': 'backup', 'target': str(self.target)})
                barrier = ('backup-barrier' if phase == 'backup_before_root'
                           else 'backup-durable-barrier')
                wait_until((process.home/barrier).exists)
                self.assertEqual(process.reap(signal.SIGKILL), -signal.SIGKILL)
            if phase == 'backup_before_root':
                self.assertFalse(self.target.exists())

    def _check_source_survives(self, storage_only):
        peer_type = StoragePeer if storage_only else Peer
        with service(self.home/'source-restart', self.data,
                     storage_only=storage_only) as process:
            with peer_type(process.ready()) as peer:
                status = peer.call('status')
                self.assertEqual(status['version'], 2)
                answer = peer.call('apply', expected=2, changes=[[77, 9]])
                self.assertEqual(answer['version'], 3)
                pinned = peer.call('pin')
                self.assertEqual(pinned['version'], 3)

    def test_sigkill_before_publication(self):
        self._crash('backup_before_root', False)
        # The final location never appeared; the killed process could not remove
        # its staging directory, but the unique staging name must not block reuse.
        self.assertFalse(self.target.exists())
        debris = list(self.target.parent.glob('.rmp-backup-*'))
        self.assertEqual(len(debris), 1)
        with service(self.home/'retry-service', self.data) as process:
            with Peer(process.ready()) as peer:
                self.assertEqual(peer.call('backup', target=str(self.target)),
                                 {'version': 2})
        self.assertTrue(self.target.exists())
        self._check_source_survives(False)
        with service(self.home/'open-retry', self.target) as reopened:
            with Peer(reopened.ready()) as peer:
                self.assertEqual(peer.call('status')['version'], 2)

    def test_sigkill_after_durable_publication(self):
        self._crash('backup_durable', False)
        # The success reply was never delivered, but the durable target opens.
        self.assertTrue(self.target.exists())
        with service(self.home/'open-backup', self.target) as reopened:
            with Peer(reopened.ready()) as peer:
                status = peer.call('status')
                self.assertEqual((status['version'], status['keys']), (2, 34))
                handle = peer.call('pin')['handle']
                compare(peer.call('rank', handle=handle, x=4096),
                        {k: k % 7 + 1 for k in range(32)} | {4096: 5, -4096: 3},
                        2, 'rank', {'x': 4096})
        self._check_source_survives(False)

    def test_storage_sigkill_before_publication(self):
        self._crash('backup_before_root', True)
        self.assertFalse(self.target.exists())
        self._check_source_survives(True)

    def test_storage_sigkill_after_durable_publication(self):
        self._crash('backup_durable', True)
        self.assertTrue(self.target.exists())
        self._check_source_survives(True)


if __name__ == '__main__':
    unittest.main()
