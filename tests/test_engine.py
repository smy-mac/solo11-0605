import json
from pathlib import Path
import random
import tempfile
import threading
import time
import unittest

from ranked_multiset_pages import Engine, Error, Unknown
from ranked_multiset_pages.tree import LIMIT, LOW
from tests.support import compare, update


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)

    def test_ordered_updates_and_atomic_rejections(self):
        with Engine(self.path) as e:
            owner = object()
            empty = e.pin(owner)['handle']
            self.assertEqual(e.read(owner, 'rank', dict(handle=empty, x=0))['rank'], 0)
            self.assertIsNone(e.read(owner, 'neighbors', dict(handle=empty, x=0))['successor'])
            with self.assertRaisesRegex(Error, 'select_bounds'):
                e.read(owner, 'select', dict(handle=empty, i=0))
            e.apply(0, [[LOW, 3], [LIMIT, 3], [0, LIMIT-6]])
            full = e.pin(owner)['handle']
            snapshot = {p.name: p.read_bytes() for p in self.path.iterdir()}
            invalid = ([[0, 1], [0, -1]], [[LOW, LIMIT]], [[2, -1], [2, 1]],
                       [[0, -1], [2, -1]], [[0, 1.5]], [[True, 1]], [[LIMIT+1, 1]],
                       [[0, 0]], [[0, LOW-1]], [[0]], [], [[0, 1]]*33)
            for rows in invalid:
                with self.subTest(rows=rows), self.assertRaises(Error):
                    e.apply(1, rows)
            self.assertEqual(snapshot, {p.name: p.read_bytes() for p in self.path.iterdir()})
            self.assertEqual(e.apply(1, [[0, -1], [0, 1]])['version'], 2)
            for op, params in [('rank', {'x': LIMIT}), ('select', {'i': LIMIT-1}),
                               ('neighbors', {'x': LOW}), ('scan', {'lo': LIMIT, 'hi': LIMIT})]:
                out = e.read(owner, op, dict(params, handle=full))
                compare(json.loads(json.dumps(out)), {LOW:3, LIMIT:3, 0:LIMIT-6}, 1, op, params)
            with self.assertRaisesRegex(Error, 'reversed_interval'):
                e.read(owner, 'scan', dict(handle=full, lo=5, hi=2))

    def test_multilevel_tree_oracle_and_cold_reads(self):
        rng = random.Random(20831)
        oracle = {}
        with Engine(self.path) as e:
            for start in range(0, 1536, 32):
                rows = [[k*4, rng.randint(1, 7)] for k in range(start, start+32)]
                e.apply(e.root.version, rows)
                update(oracle, rows)
            self.assertGreaterEqual(e.height, 3)
            self.assertGreater(e.stats['splits'], 64)
            owner = object()
            old = e.pin(owner)['handle']
            version = e.root.version
            for op, params in [('rank', {'x': 1025}), ('select', {'i': 2000})]:
                e.clear_cache()
                out = e.read(owner, op, dict(params, handle=old))
                self.assertGreater(out['page_reads'], 0)
                self.assertLessEqual(out['page_reads'], e.height)
                self.assertLess(out['page_reads'], len(oracle)//32)
                compare(out, oracle, version, op, params)
            scan = dict(lo=9, hi=5019, limit=37)
            while True:
                out = e.read(owner, 'scan', dict(scan, handle=old))
                compare(json.loads(json.dumps(out)), oracle, version, 'scan', scan)
                if not out['has_more']:
                    break
                scan['after'] = out['after']
            keys = list(oracle)
            rng.shuffle(keys)
            for start in range(0, len(keys), 32):
                e.apply(e.root.version, [[k, -oracle[k]] for k in keys[start:start+32]])
                if start % 128 == 0:
                    e.compact()
            self.assertEqual((e.height, e.keys, e.total), (0, 0, 0))
            self.assertGreaterEqual(e.stats['root_shrinks'], 2)
            self.assertGreater(e.stats['merges'], 64)
            self.assertGreater(e.stats['borrows'], 0)
            self.assertGreater(e.status()['pending_bytes'], 0)
            compare(e.read(owner, 'select', dict(handle=old, i=2000)), oracle, version, 'select', {'i':2000})
            e.release(owner, old)
            e.maintain()
            self.assertEqual(e.status()['pending_bytes'], 0)
            self.assertGreater(e.status()['reclaimed_bytes'], 0)
        with Engine(self.path) as e:
            self.assertEqual(e.total, 0)

    def test_limits_and_reference_expiry(self):
        with Engine(self.path, key_limit=2, waterline=5000, capacity=9000, view_seconds=.05) as e:
            e.apply(0, [[1, 1], [2, 1]])
            owner = object()
            tokens = [e.pin(owner)['handle'] for _ in range(6)]
            with self.assertRaisesRegex(Error, 'view_limit'):
                e.pin(owner)
            out = e.status()
            for rows, code in [([[3, 1]], 'key_limit'), ([[2, 1]], 'quota')]:
                with self.assertRaisesRegex(Error, code):
                    e.apply(1, rows)
            self.assertEqual(out, e.status())
            with self.assertRaisesRegex(Error, 'invalid_view'):
                e.read(object(), 'rank', dict(handle=tokens[0], x=2))
            e.compact()
            before = e.status()
            with self.assertRaisesRegex(Error, 'quota'):
                e.compact()
            self.assertEqual(e.status(), before)
            with e._reading(owner, tokens[0]):
                time.sleep(.07)
                e.maintain()
                self.assertEqual(e.status()['pinned'], 0)
                self.assertGreater(e.status()['pending_bytes'], 0)
            e.maintain()
            self.assertEqual(e.status()['pending_bytes'], 0)
            with self.assertRaisesRegex(Error, 'invalid_view'):
                e.release(owner, tokens[0])

    def test_indeterminate_io_stops_acceptance(self):
        def fail(phase):
            if phase == 'apply_before_root':
                raise OSError('injected I/O error')
        with Engine(self.path, hook=fail) as e:
            with self.assertRaises(Unknown):
                e.apply(0, [[4, 1]])
            with self.assertRaisesRegex(Error, 'unavailable'):
                e.apply(0, [[5, 1]])
        with Engine(self.path) as e:
            self.assertEqual((e.root.version, e.total), (0, 0))
            self.assertEqual(e.apply(0, [[5, 1]])['version'], 1)
