"""Automated regression for the durable claim / pending-batch / settle / return API.

Covers engine semantics and rejection contracts, the real TCP protocol (including
two-connection competition), the seed-20831 three-connection timeline with the
2 MiB directory peak gate, and the four real-process SIGKILL recovery branches.

The heavier warmup/three-formal measurement controller lives in
``tools/verify_claim_batch.py``; these tests run the same scenario once so the
repository's standard offline ``unittest discover`` command exercises it.
"""
import tempfile
import unittest
from pathlib import Path

from ranked_multiset_pages import Engine, Error
from ranked_multiset_pages.tree import LIMIT
from tests.claim_scenario import (
    PEAK_LIMIT,
    independent_claim,
    run_sigkill_regression,
    run_timeline,
)
from tests.support import Peer, Service
from tests.workload import plan


class ClaimEngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'data'

    def test_seed_20831_geometry_and_persistence(self):
        spec = plan()
        table = dict(spec['initial'])
        with Engine(self.path) as e:
            version = 0
            for start in range(0, len(spec['initial']), 32):
                e.apply(version, spec['initial'][start:start + 32])
                version += 1
            self.assertEqual(version, 65)
            expected = independent_claim(table, 0, 105)
            self.assertEqual(len(expected), 26)
            self.assertEqual(dict(expected)[-4000], 1)
            answer = e.claim(65, 0, 105)
            self.assertEqual(answer['version'], 66)
            self.assertEqual(answer['items'], expected)
            bid = answer['batch']
            view = e.batch_view()['batch']
            self.assertEqual(view, dict(id=bid, version=66, items=expected))
            self.assertEqual(e.status()['total'], sum(table.values()) - 105)
            # 25 of the 26 claimed keys are fully consumed; only -4000 survives.
            self.assertEqual(e.status()['keys'], 2025)
        with Engine(self.path) as reopened:
            view = reopened.batch_view()['batch']
            self.assertIsNotNone(view)
            self.assertEqual((view['id'], view['version'], view['items']),
                             (bid, 66, expected))
            self.assertEqual(reopened.status()['version'], 66)

    def test_rejection_matrix_leaves_state_untouched(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 3], [2, 5]])
            before = e.status()
            # Expected version conflict.
            with self.assertRaisesRegex(Error, 'version_conflict'):
                e.claim(0, 0, 1)
            # Range out of bounds (endpoint inside/beyond the expanded multiset).
            for start, count in [(0, 9), (8, 1), (100, 1), (0, 0), (-1, 1)]:
                with self.subTest(start=start, count=count):
                    with self.assertRaises(Error):
                        e.claim(1, start, count)
            # More than 32 distinct keys intersecting the range.
            rows = [[100 + i, 1] for i in range(33)]
            with Engine(Path(self.temp.name) / 'many') as many:
                v = 0
                for chunk in (rows[:32], rows[32:]):
                    many.apply(v, chunk)
                    v += 1
                with self.assertRaisesRegex(Error, 'claim_keys_limit'):
                    many.claim(2, 0, 33)
                self.assertIsNone(many.batch_view()['batch'])
                self.assertEqual(many.status()['version'], 2)
                # Exactly 32 keys is allowed.
                ok = many.claim(2, 0, 32)
                self.assertEqual(len(ok['items']), 32)
            # A pending batch blocks further claims; the original is untouched.
            first = e.claim(1, 0, 4)
            bid = first['batch']
            with self.assertRaisesRegex(Error, 'batch_pending'):
                e.claim(1, 0, 1)
            self.assertEqual(e.batch_view()['batch']['id'], bid)
            self.assertEqual(e.status()['version'], before['version'] + 1)
            snapshot = {p.name: p.read_bytes() for p in self.path.iterdir()}
            with self.assertRaisesRegex(Error, 'batch_pending'):
                e.claim(2, 0, 1)
            self.assertEqual({p.name: p.read_bytes() for p in self.path.iterdir()}, snapshot)

    def test_settle_and_return_ids(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 3], [2, 5]])
            claimed = e.claim(1, 0, 4)
            bid = claimed['batch']
            self.assertEqual(claimed['items'], [[1, 3], [2, 1]])
            with self.assertRaisesRegex(Error, 'unknown_batch'):
                e.settle_batch('not-the-id')
            settled = e.settle_batch(bid)
            self.assertEqual(settled['version'], 2)
            self.assertIsNone(e.batch_view()['batch'])
            # Settle does not restore multiplicities: key2 keeps 4 copies.
            owner = object()
            handle = e.pin(owner)['handle']
            settled_view = e.read(owner, 'select', dict(handle=handle, i=3))
            self.assertEqual((settled_view['key'], settled_view['count'],
                              settled_view['first'], settled_view['version']), (2, 4, 0, 2))
            e.release(owner, handle)
            # The settled id cannot return.
            with self.assertRaisesRegex(Error, 'unknown_batch'):
                e.return_batch(bid)
            # A fresh batch covering the remaining four copies can be returned.
            second = e.claim(2, 0, 4)
            self.assertEqual(second['version'], 3)
            self.assertEqual(second['items'], [[2, 4]])
            out = e.return_batch(second['batch'])
            self.assertEqual(out['version'], 4)
            self.assertIsNone(e.batch_view()['batch'])
            # B1 was settled (its decrement is final); only B2's key 2 returns.
            owner = object()
            handle = e.pin(owner)['handle']
            answer = e.read(owner, 'select', dict(handle=handle, i=0))
            self.assertEqual((answer['key'], answer['count'], answer['first'],
                              answer['version']), (2, 4, 0, 4))
            e.release(owner, handle)

    def test_return_overflow_keeps_batch_for_same_id_retry(self):
        with Engine(self.path) as e:
            e.apply(0, [[LIMIT, LIMIT]])
            claimed = e.claim(1, 0, 1)
            bid = claimed['batch']
            # An ordinary write refills the claimed copy to the ceiling.
            e.apply(2, [[LIMIT, 1]])
            with self.assertRaisesRegex(Error, 'multiplicity_overflow'):
                e.return_batch(bid)
            # Whole batch is still pending with the same id and claim items.
            view = e.batch_view()['batch']
            self.assertEqual(view['id'], bid)
            self.assertEqual(view['items'], [[LIMIT, 1]])
            self.assertEqual(e.status()['version'], 3)
            # Adjust the set, then retry with the same id.
            e.apply(3, [[LIMIT, -1]])
            out = e.return_batch(bid)
            self.assertEqual(out['version'], 5)
            self.assertIsNone(e.batch_view()['batch'])
            owner = object()
            handle = e.pin(owner)['handle']
            answer = e.read(owner, 'select', dict(handle=handle, i=LIMIT - 1))
            self.assertEqual((answer['key'], answer['count']), (LIMIT, LIMIT))
            e.release(owner, handle)

    def test_return_key_limit_keeps_batch_for_retry(self):
        with Engine(Path(self.temp.name) / 'keylim', key_limit=2) as e:
            e.apply(0, [[1, 1], [2, 1]])
            claimed = e.claim(1, 0, 1)  # removes key 1 -> one key
            bid = claimed['batch']
            e.apply(2, [[3, 1]])  # fills the two-key allowance
            with self.assertRaisesRegex(Error, 'key_limit'):
                e.return_batch(bid)
            self.assertEqual(e.batch_view()['batch']['id'], bid)
            self.assertEqual(e.status()['version'], 3)
            e.apply(3, [[3, -1]])  # maintenance frees a key slot
            out = e.return_batch(bid)
            self.assertEqual(out['version'], 5)
            self.assertEqual(e.status()['keys'], 2)

    def test_return_quota_rejection_keeps_batch(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 5], [2, 5]])
            bid = e.claim(1, 0, 3)['batch']
            original_budget = Engine._budget

            def reject_budget(self, root, data, log, new, limit, tail=b''):
                raise Error('quota')

            Engine._budget = reject_budget
            try:
                with self.assertRaisesRegex(Error, 'quota'):
                    e.return_batch(bid)
            finally:
                Engine._budget = original_budget
            self.assertEqual(e.batch_view()['batch']['id'], bid)
            self.assertEqual(e.status()['version'], 2)
            out = e.return_batch(bid)
            self.assertEqual(out['version'], 3)
            self.assertIsNone(e.batch_view()['batch'])


class ClaimServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name) / 'svc-home'
        self.data = Path(self.temp.name) / 'data'
        self.svc = Service(self.home, self.data)
        self.addCleanup(self._reap)
        self.port = self.svc.ready()

    def _reap(self):
        if self.svc.status is None:
            self.svc.reap(15, 10)

    def test_protocol_lifecycle_new_connection_view_and_race(self):
        with Peer(self.port) as a, Peer(self.port) as b, Peer(self.port) as other:
            a.call('apply', expected=0, changes=[[1, 3], [2, 5]])
            claim = a.call('claim', expected=1, start=0, count=4)
            self.assertEqual(claim['version'], 2)
            self.assertEqual(claim['items'], [[1, 3], [2, 1]])
            bid = claim['batch']
            # Any new connection sees the identical pending batch.
            viewed = other.call('batch')['batch']
            self.assertEqual(viewed['id'], bid)
            self.assertEqual((viewed['version'], viewed['items']), (2, [[1, 3], [2, 1]]))
            # Unknown ids are explicitly rejected.
            self.assertEqual(a.raw('settle', batch='nope')['error'], 'unknown_batch')
            self.assertEqual(a.raw('return', batch='nope')['error'], 'unknown_batch')
            # Two connections racing a fresh claim produce exactly one batch.
            a.call('settle', batch=bid)
            self.assertIsNone(a.call('batch')['batch'])
            a.call('apply', expected=2, changes=[[9, 1]])  # v3
            results = []
            sockets = []
            try:
                for _ in range(2):
                    peer = Peer(self.port)
                    sockets.append(peer)
                from ranked_multiset_pages.service import send, receive
                for peer in sockets:
                    send(peer.sock, dict(op='claim', expected=3, start=0, count=1))
                for peer in sockets:
                    results.append(receive(peer.sock, 10))
            finally:
                for peer in sockets:
                    peer.sock.close()
            oks = [r for r in results if r.get('ok')]
            errors = [r.get('error') for r in results if not r.get('ok')]
            self.assertEqual(len(oks), 1, results)
            self.assertEqual(oks[0]['version'], 4)
            self.assertIn(errors[0], ('batch_pending', 'version_conflict'))
            current = other.call('batch')['batch']
            self.assertEqual(current['id'], oks[0]['batch'])
            self.assertEqual(other.call('status')['version'], 4)

    def test_wire_rejection_codes(self):
        with Peer(self.port) as p:
            p.call('apply', expected=0, changes=[[k, 1] for k in range(32)])
            p.call('apply', expected=1, changes=[[200, 1]])
            self.assertEqual(p.raw('claim', expected=9, start=0, count=1)['error'],
                             'version_conflict')
            self.assertEqual(p.raw('claim', expected=2, start=0, count=999)['error'],
                             'claim_bounds')
            self.assertEqual(p.raw('claim', expected=2, start=0, count=33)['error'],
                             'claim_keys_limit')
            status = p.call('status')
            self.assertEqual(status['version'], 2)
            self.assertIsNone(p.call('batch')['batch'])
            ok = p.call('claim', expected=2, start=0, count=32)
            self.assertEqual(len(ok['items']), 32)
            self.assertEqual(p.raw('claim', expected=2, start=0, count=1)['error'],
                             'batch_pending')

    def test_operation_aliases_and_id_field(self):
        with Peer(self.port) as p:
            p.call('apply', expected=0, changes=[[7, 3], [8, 2]])
            claim = p.call('claim_batch', expected=1, start=0, count=4)
            bid = claim['batch']
            self.assertEqual(claim['version'], 2)
            # ``pending`` is an alias for the batch view; ``id`` is accepted.
            viewed = p.call('pending')['batch']
            self.assertEqual(viewed['id'], bid)
            settled = p.call('settle_batch', id=bid)
            self.assertEqual(settled['version'], 2)
            self.assertIsNone(p.call('batch')['batch'])
            # A second batch via the canonical op, returned via the alias op
            # and the ``batch_id`` field.  After the settled first claim only
            # one copy of key 8 remains.
            second = p.call('claim', expected=2, start=0, count=1)
            self.assertEqual(second['version'], 3)
            self.assertEqual(second['items'], [[8, 1]])
            out = p.call('return_batch', batch_id=second['batch'])
            self.assertEqual(out['version'], 4)
            self.assertIsNone(p.call('pending')['batch'])


class ClaimTimelineIntegrationTests(unittest.TestCase):
    def test_seed_20831_three_connection_timeline_and_2mib_cap(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home = Path(temp.name) / 'timeline'
        report = run_timeline(home, plan(), round_label='unittest')
        self.assertTrue(report['ok'])
        self.assertEqual(len(report['checks']), 43)
        self.assertTrue(all(c['passed'] for c in report['checks']))
        self.assertLessEqual(report['phases']['peak_bytes_through_v68'], PEAK_LIMIT)
        self.assertLessEqual(report['peak_bytes'], PEAK_LIMIT)
        self.assertEqual(report['service_exit'], 0)


class ClaimSigkillIntegrationTests(unittest.TestCase):
    def test_four_sigkill_recovery_branches(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        report = run_sigkill_regression(Path(temp.name) / 'kill')
        self.assertTrue(report['ok'], report)
        self.assertEqual(len(report['branches']), 4)
        for branch in report['branches']:
            self.assertTrue(branch['ok'], branch)


if __name__ == '__main__':
    unittest.main(verbosity=2)
