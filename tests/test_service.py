import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import unittest

from ranked_multiset_pages.service import LENGTH, receive, send
from ranked_multiset_pages.store import FRAME, Root, frame
from ranked_multiset_pages.tree import LIMIT, SIZE, Page, decode, encode
from tests.storage_transport import StoragePeer
from tests.support import PYTHON, ROOT, Peer, compare, connect, service, wait_until


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.data = self.home/'data'

    def validate(self, peer, table, version, handle=None):
        if handle is None:
            pinned = peer.call('pin')
            self.assertEqual((pinned['version'], pinned['total']), (version, sum(table.values())))
            handle = pinned['handle']
        queries = [('rank', {'x': 20}), ('neighbors', {'x': 20}), ('scan', {'limit': 15, 'after': 12})]
        if table:
            queries.append(('select', {'i': sum(table.values())//2}))
        for op, params in queries:
            compare(peer.call(op, handle=handle, **params), table, version, op, params)
        return handle

    def seed(self, peer):
        table = {k: 2 for k in range(32)}
        self.assertEqual(peer.call('apply', expected=0, changes=list(table.items()))['version'], 1)
        return table

    def test_sigkill_at_five_publication_boundaries(self):
        self._sigkill(False)

    def test_storage_sigkill_at_five_publication_boundaries(self):
        self._sigkill(True)

    def _sigkill(self, storage_only):
        peer_type = StoragePeer if storage_only else Peer
        for phase in ('apply_partial_wal', 'apply_before_root', 'apply_durable',
                      'compact_before_root', 'compact_durable'):
            with self.subTest(phase=phase):
                data = self.home/phase
                with service(self.home/(phase+'-first'), data, phase, storage_only=storage_only) as first:
                    with peer_type(first.ready()) as peer:
                        table = self.seed(peer)
                        handle = self.validate(peer, table, 1)
                        old = peer.call('status')
                        (first.home/'arm').touch()
                        compact = phase.startswith('compact')
                        request = {'op': 'compact'} if compact else {
                            'op':'apply', 'expected':1, 'changes': [[8, -2], [40, 3]]}
                        if storage_only:
                            peer.pending(request)
                        else:
                            send(peer.sock, request)
                        wait_until((first.home/'barrier').exists)
                        self.assertEqual(first.reap(signal.SIGKILL), -signal.SIGKILL)
                        if phase == 'apply_partial_wal':
                            self.assertGreater((data/'g1.wal').stat().st_size, old['wal_end'])
                with service(self.home/(phase+'-restart'), data, storage_only=storage_only) as restarted:
                    with peer_type(restarted.ready()) as peer:
                        durable = phase.endswith('durable')
                        version = 2 if durable and not compact else 1
                        generation = 2 if durable and compact else 1
                        status = peer.call('status')
                        self.assertEqual((status['version'], status['generation']), (version, generation))
                        self.assertEqual((data/f'g{generation}.wal').stat().st_size, status['wal_end'])
                        self.assertEqual((data/f'g{generation}.pages').stat().st_size, status['page_end'])
                        self.assertFalse((data/'ROOT.tmp').exists())
                        self.assertFalse((data/'BATCH.tmp').exists())
                        self.assertEqual(len(list(data.iterdir())), 4)
                        if not durable:
                            self.assertEqual((status['wal_end'], status['page_end']), (old['wal_end'], old['page_end']))
                        if durable and not compact:
                            del table[8]
                            table[40] = 3
                        self.assertEqual(peer.raw('rank', handle=handle, x=1)['error'], 'invalid_view')
                        verified = self.validate(peer, table, version)
                        compare(peer.call('scan', handle=verified), table, version, 'scan', {})
                        first_index = 0
                        for key, count in sorted(table.items()):
                            self.assertEqual(peer.call('rank', handle=verified, x=key)['rank'], first_index)
                            for index in {first_index, first_index+count-1}:
                                compare(peer.call('select', handle=verified, i=index), table, version, 'select', {'i':index})
                            first_index += count
                        self.assertEqual(peer.call('apply', expected=version, changes=[[70, 6]])['version'], version+1)
                        table[70] = 6
                        self.validate(peer, table, version+1)

    def test_corruption_keeps_files_before_cleanup(self):
        self._corruption(False)

    def test_storage_corruption_keeps_files_before_cleanup(self):
        self._corruption(True)

    def _corruption(self, storage_only):
        peer_type = StoragePeer if storage_only else Peer
        for variant in ('page_short', 'wal_damage', 'count_damage', 'missing_root'):
            with self.subTest(variant=variant):
                data = self.home/variant
                with service(self.home/(variant+'-seed'), data, storage_only=storage_only) as first:
                    with peer_type(first.ready()) as peer:
                        self.seed(peer)
                        peer.call('apply', expected=1, changes=[[40, 2]])
                pages, wal = data/'g1.pages', data/'g1.wal'
                if variant == 'page_short':
                    with pages.open('r+b') as file:
                        file.truncate(pages.stat().st_size-1)
                elif variant == 'wal_damage':
                    with wal.open('r+b') as file:
                        file.seek(-1, os.SEEK_END)
                        byte = file.read(1)
                        file.seek(-1, os.SEEK_END)
                        file.write(bytes([byte[0]^1]))
                elif variant == 'missing_root':
                    (data/'ROOT').unlink()
                else:
                    raw = pages.read_bytes()
                    root_num = len(raw)//SIZE
                    node = decode(raw[-SIZE:], root_num)
                    key, child, weight = node.items[0]
                    wrong = Page(node.level, ((key, child, weight+1), *node.items[1:]))
                    new = raw[:-SIZE]+encode(root_num, wrong)
                    pages.write_bytes(new)
                    log = wal.read_bytes()
                    _, checkpoint_size, *_ = FRAME.unpack_from(log)
                    _, first_size, *_ = FRAME.unpack_from(log, checkpoint_size)
                    end = checkpoint_size+first_size
                    _, _, before, after, start, stop, root, *_ = FRAME.unpack_from(log, end)
                    wal.write_bytes(log[:end]+frame(before, after, start, new[(start-1)*SIZE:(stop-1)*SIZE], root, [(40, 2)]))
                (data/'ROOT.tmp').write_bytes(b'abandoned candidate')
                (data/'g2.pages').write_bytes(b'abandoned pages')
                def digests():
                    return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data.iterdir()}
                saved = digests()
                with service(self.home/(variant+'-reject'), data, storage_only=storage_only) as process:
                    self.assertEqual(process.reap(), 1)
                    self.assertEqual(process.out.read_text(), '')
                    self.assertIn({'count_damage':'subtree_metadata', 'page_short':'committed_truncation',
                                   'wal_damage':'wal_checksum', 'missing_root':'missing_or_short_root'}[variant],
                                  process.err.read_text())
                self.assertEqual(digests(), saved)

    def test_competing_writers_and_old_client_overlaps_publication(self):
        with service(self.home/'overlap', self.data, 'apply_before_root') as process:
            port = process.ready()
            with Peer(port) as writer, Peer(port) as other:
                table = self.seed(writer)
                cli_args = [PYTHON, '-B', '-m', 'ranked_multiset_pages', 'client', '--port', str(port)]
                log = self.home/'cli.stderr'
                cli = None
                try:
                    with log.open('wb') as err, subprocess.Popen(cli_args, cwd=ROOT, stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=err, text=True) as cli:
                        def call(op, **params):
                            cli.stdin.write(json.dumps(dict(op=op, **params))+'\n')
                            cli.stdin.flush()
                            line = cli.stdout.readline()
                            print('CLI stdout', line, end='')
                            answer = json.loads(line)
                            self.assertTrue(answer.pop('ok'))
                            return answer
                        pin = call('pin')['handle']
                        (process.home/'arm').touch()
                        send(writer.sock, dict(op='apply', expected=1, changes=[[-1, 7]]))
                        wait_until((process.home/'barrier').exists)
                        send(other.sock, dict(op='apply', expected=1, changes=[[100, 1]]))
                        try:
                            compare(call('select', handle=pin, i=32), table, 1, 'select', {'i':32})
                        finally:
                            (process.home/'resume').touch()
                        self.assertTrue(receive(writer.sock, 6)['ok'])
                        self.assertEqual(receive(other.sock, 6)['error'], 'version_conflict')
                        writer.call('compact')
                        self.assertGreater(writer.call('status')['pending_bytes'], 0)
                        compare(call('select', handle=pin, i=32), table, 1, 'select', {'i':32})
                        table[-1] = 7
                        fresh = self.validate(writer, table, 2)
                        compare(writer.call('select', handle=fresh, i=32), table, 2, 'select', {'i':32})
                        writer.call('apply', expected=2, changes=[[-1, -7], [0, -2]])
                        del table[-1], table[0]
                        self.assertEqual(writer.call('status')['height'], 1)
                        merged = self.validate(writer, table, 3)
                        compare(writer.call('select', handle=merged, i=32), table, 3, 'select', {'i':32})
                        compare(call('select', handle=pin, i=32), {k:2 for k in range(32)}, 1, 'select', {'i':32})
                        call('release', handle=pin)
                        wait_until(lambda: writer.call('status')['pending_bytes'] == 0)
                        cli.stdin.close()
                        self.assertEqual(cli.wait(timeout=5), 0)
                finally:
                    print('CLI', cli_args, 'exit', cli.returncode if cli else None,
                          'stderr', log.read_text() if log.exists() else '')

    def test_frame_eof_connections_lock_and_queued_shutdown(self):
        with service(self.home/'blocked', self.data, 'apply_before_root') as process:
            port = process.ready()
            with service(self.home/'lock', self.data) as second:
                self.assertEqual(second.reap(), 1)
                self.assertIn('busy', second.err.read_text())
            with Peer(port) as active, Peer(port) as queued, Peer(port) as extra:
                self.seed(active)
                with connect(port) as short:
                    short.sendall(LENGTH.pack(100)+b'{')
                    short.shutdown(socket.SHUT_WR)
                    short.settimeout(2)
                    self.assertEqual(short.recv(1), b'')
                with connect(port) as large:
                    large.sendall(LENGTH.pack(65537))
                    large.settimeout(2)
                    self.assertEqual(large.recv(1), b'')
                # Let the EOF handlers finish returning the connection slots.
                time.sleep(.1)
                visitors = [Peer(port) for _ in range(5)]
                try:
                    for peer in visitors:
                        peer.call('status')
                    with Peer(port) as ninth:
                        self.assertEqual(receive(ninth.sock, 6)['error'], 'busy')
                finally:
                    for peer in visitors:
                        peer.sock.close()
                (process.home/'arm').touch()
                send(active.sock, dict(op='apply', expected=1, changes=[[40, 3]]))
                wait_until((process.home/'barrier').exists)
                send(queued.sock, dict(op='apply', expected=2, changes=[[99, 1]]))
                time.sleep(.1)
                self.assertEqual(extra.raw('compact')['error'], 'busy')
                self.assertEqual(receive(queued.sock, 6)['error'], 'queue_timeout')
                send(queued.sock, dict(op='apply', expected=2, changes=[[98, 1]]))
                time.sleep(.1)
                start = time.monotonic()
                os.kill(process.proc.pid, signal.SIGTERM)
                queued.sock.settimeout(2)
                while queued.sock.recv(4096):
                    pass
                (process.home/'resume').touch()
                self.assertEqual(process.reap(), 0)
                self.assertLess(time.monotonic()-start, 10)
        with service(self.home/'after-close', self.data) as process:
            with Peer(process.ready()) as peer:
                status = peer.call('status')
                self.assertEqual((status['version'], status['keys']), (2, 33))

    def test_shutdown_with_live_read(self):
        with service(self.home/'live-read', self.data, 'read') as process:
            with Peer(process.ready()) as peer:
                self.seed(peer)
                handle = peer.call('pin')['handle']
                (process.home/'arm').touch()
                send(peer.sock, dict(op='select', handle=handle, i=2))
                wait_until((process.home/'barrier').exists)
                start = time.monotonic()
                self.assertEqual(process.reap(signal.SIGTERM, timeout=10), 124)
                self.assertLess(time.monotonic()-start, 10)
        with service(self.home/'read-restart', self.data) as process:
            with Peer(process.ready()) as peer:
                self.assertEqual(peer.call('status')['version'], 1)

    def test_version_exhaustion(self):
        self.data.mkdir()
        log = frame(LIMIT, LIMIT, 1, b'', 0, ())
        (self.data/'ROOT').write_bytes(Root(1, LIMIT, 0, 0, len(log)).encode())
        (self.data/'g1.pages').touch()
        (self.data/'g1.wal').write_bytes(log)
        from ranked_multiset_pages.store import journal_encode
        (self.data/'BATCH').write_bytes(journal_encode(()))
        with service(self.home/'last', self.data) as process:
            with Peer(process.ready()) as peer:
                before = peer.call('status')
                self.assertEqual(peer.raw('apply', expected=LIMIT, changes=[[1, 1]])['error'], 'version_exhausted')
                self.assertEqual(peer.call('status'), before)
