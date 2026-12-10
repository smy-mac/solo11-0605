"""Automated regression for durable version undo (the seed-20831 acceptance).

Fast in-process semantics and protocol races live here; the full prescribed
mixed-load round with the 4 MiB byte peak is exercised by
``tests.undo_scenario.full_round`` (and by ``tools/verify_undo.py`` with one
warmup plus three formal rounds).  The deterministic SIGKILL branches and
the publication-barrier overlap check run as real subprocess services.
"""
import json
from pathlib import Path
import signal
import tempfile
import threading
import time
import unittest

from ranked_multiset_pages import Engine, Error
from ranked_multiset_pages.tree import LOW
from ranked_multiset_pages.service import receive, send
from tests.support import Peer, wait_until
from tests import undo_scenario as scenario


class UndoEngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'data'

    def test_window_math_eight_commits_and_reset(self):
        with Engine(self.path) as e:
            owner = object()
            for commit in range(9):  # versions 1..9; key commit survives only in v1
                self.assertEqual(e.apply(commit, [[100 + commit, 1]])['version'], commit + 1)
            status = e.status()
            self.assertEqual((status['version'], status['undo_commits'], status['undo_oldest']),
                             (9, 8, 1))
            # Target 0 is nine commits back: beyond the eight-commit window.
            with self.assertRaisesRegex(Error, 'undo_expired'):
                e.undo(9, 0)
            # Future/equal target and bad expected versions are explicit.
            with self.assertRaisesRegex(Error, 'invalid_target'):
                e.undo(9, 9)
            with self.assertRaisesRegex(Error, 'invalid_target'):
                e.undo(9, 10)
            with self.assertRaisesRegex(Error, 'version_conflict'):
                e.undo(8, 1)
            with self.assertRaisesRegex(Error, 'invalid_version'):
                e.undo(9, -1)
            with self.assertRaisesRegex(Error, 'invalid_version'):
                e.undo(9, '1')
            self.assertEqual(e.status()['version'], 9)

            result = e.undo(9, 1)  # reverse commits expected 1..8 -> content of v1
            self.assertEqual(result['version'], 10)
            self.assertEqual((result['commits'], result['changed']), (8, 8))
            status = e.status()
            self.assertEqual((status['version'], status['undo_commits'], status['undo_oldest']),
                             (10, 0, 10))
            handle = e.pin(owner)['handle']
            rows = dict(e.read(owner, 'scan', dict(handle=handle, limit=128))['items'])
            self.assertEqual(rows, {100: 1})
            # The old v9 fixed view still reads the pre-undo content.
            old_owner = object()
            old = e.pin(old_owner)['handle']
            self.assertEqual(e.read(old_owner, 'rank', dict(handle=old, x=100))['rank'], 0)
            e.release(owner, handle)

            # Reset: a new ordinary commit re-accumulates a one-commit range.
            self.assertEqual(e.apply(10, [[200, 1]])['version'], 11)
            self.assertEqual((e.status()['undo_commits'], e.status()['undo_oldest']), (1, 10))
            again = e.undo(11, 10)
            self.assertEqual(again['version'], 12)
            handle = e.pin(owner)['handle']
            rows = dict(e.read(owner, 'scan', dict(handle=handle, limit=128))['items'])
            self.assertEqual(rows, {100: 1})
            e.release(owner, handle)

    def test_offset_batch_occupies_a_window_slot(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 1], [2, 1]])           # v1
            e.apply(1, [[1, 1], [1, -1]])           # legal offset batch -> v2
            e.apply(2, [[3, 1]])                    # v3
            status = e.status()
            self.assertEqual((status['undo_commits'], status['undo_oldest']), (3, 0))
            # Undo to 0 reverses all three commits including the offset batch.
            result = e.undo(3, 0)
            self.assertEqual(result['version'], 4)
            owner = object()
            handle = e.pin(owner)['handle']
            rows = dict(e.read(owner, 'scan', dict(handle=handle, limit=128))['items'])
            self.assertEqual(rows, {})
            e.release(owner, handle)

    def test_undo_changes_more_than_32_keys_in_one_commit(self):
        with Engine(self.path) as e:
            for commit in range(8):
                rows = [[1000 + commit * 8 + j, 1] for j in range(8)]
                e.apply(commit, rows)  # v1..v8, 64 distinct keys
            result = e.undo(8, 0)
            self.assertEqual(result['version'], 9)
            self.assertGreater(result['changed'], 32)
            self.assertEqual(result['changed'], 64)
            owner = object()
            handle = e.pin(owner)['handle']
            out = e.read(owner, 'scan', dict(handle=handle, limit=128))
            self.assertEqual(out['items'], [])
            self.assertEqual(e.status()['total'], 0)
            e.release(owner, handle)

    def test_failed_undo_keeps_set_version_and_range(self):
        with Engine(self.path) as e:
            e.apply(0, [[1, 1]])
            e.apply(1, [[2, 2]])
            before = e.status()
            for target in (5, -1, 'x'):
                with self.assertRaises(Error):
                    e.undo(2, target)
            with self.assertRaisesRegex(Error, 'version_conflict'):
                e.undo(3, 0)
            after = e.status()
            self.assertEqual((after['version'], after['total'], after['undo_commits']),
                             (before['version'], before['total'], before['undo_commits']))
            owner = object()
            handle = e.pin(owner)['handle']
            self.assertEqual(e.read(owner, 'select', dict(handle=handle, i=1))['key'], 2)
            e.release(owner, handle)

    def test_capacity_rejection_leaves_state_untouched(self):
        path = Path(self.temp.name) / 'small'
        with Engine(path, capacity=10000, waterline=10000) as e:
            e.apply(0, [[1, 1]])  # v1
            e.apply(1, [[2, 1]])  # v2; two appended leaf pages already
            before = e.status()
            # Undo 2 -> 1 restores the non-empty one-key tree as a fresh
            # generation snapshot; the combined size exceeds the 10 KiB cap.
            with self.assertRaisesRegex(Error, 'quota'):
                e.undo(2, 1)
            after = e.status()
            self.assertEqual(after['version'], before['version'])
            self.assertEqual(after['undo_commits'], before['undo_commits'])
            owner = object()
            handle = e.pin(owner)['handle']
            self.assertEqual(e.read(owner, 'scan', dict(handle=handle, limit=128))['items'],
                             [(1, 1), (2, 1)])
            e.release(owner, handle)

    def test_concurrent_undo_and_apply_one_winner(self):
        with Engine(self.path) as e:
            for commit in range(3):
                e.apply(commit, [[commit + 1, 1]])  # v3, chain covers targets 0..2
            outcomes = []
            barrier = threading.Barrier(2)

            def do_undo():
                barrier.wait()
                try:
                    outcomes.append(('undo', e.undo(3, 0)))
                except Error as exc:
                    outcomes.append(('undo', str(exc)))

            def do_apply():
                barrier.wait()
                try:
                    outcomes.append(('apply', e.apply(3, [[999, 1]])))
                except Error as exc:
                    outcomes.append(('apply', str(exc)))

            threads = [threading.Thread(target=do_undo), threading.Thread(target=do_apply)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(5)
            self.assertEqual(len(outcomes), 2)
            dict_results = [result for _kind, result in outcomes if isinstance(result, dict)]
            conflicts = [result for _kind, result in outcomes if result == 'version_conflict']
            self.assertEqual(len(dict_results), 1)
            self.assertEqual(len(conflicts), 1)
            self.assertEqual(e.status()['version'], 4)


class UndoProtocolAndScenarioTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)

    def test_full_seed_scenario_round_meets_byte_cap_and_oracles(self):
        report = scenario.full_round(self.home / 'round', 'unittest')
        self.assertTrue(report['passed'], json.dumps(report.get('checks'), indent=1))
        self.assertLessEqual(report['peak_bytes'], scenario.BYTE_LIMIT)
        self.assertGreater(report['changed_keys'], 32)
        self.assertLess(report['timings']['query_max_ns'], scenario.QUERY_DEADLINE_NS)
        self.assertLess(report['timings']['change_max_ns'], scenario.CHANGE_DEADLINE_NS)

    def test_overlap_barrier_reader_on_v81(self):
        report = scenario.overlap_check(self.home / 'overlap')
        self.assertTrue(report['passed'])

    def test_sigkill_before_undo_durable(self):
        report = scenario.sigkill_branch('before', self.home / 'kill-before')
        self.assertTrue(report['passed'])

    def test_sigkill_after_undo_durable_reply_lost(self):
        report = scenario.sigkill_branch('after', self.home / 'kill-after')
        self.assertTrue(report['passed'])

    def test_protocol_race_undo_vs_apply_same_expected(self):
        home = self.home / 'race'
        prep = scenario.prepare_v81(home, home / 'data', run2_phase='undo_before_root')
        winner_undo = Peer(prep.port)
        contender = Peer(prep.port)
        try:
            (prep.server.home / 'arm').touch()
            send(winner_undo.sock, {'op': 'undo', 'expected': 81, 'target': 73})
            wait_until(lambda: (prep.server.home / 'barrier').exists(), 10)
            send(contender.sock, {'op': 'apply', 'expected': 81, 'changes': [[5000, 1]]})
            time.sleep(0.2)  # let the queued job reach the writer queue
            (prep.server.home / 'resume').touch()
            undo_answer = receive(winner_undo.sock, 17)
            apply_answer = receive(contender.sock, 17)
            self.assertTrue(undo_answer['ok'], undo_answer)
            self.assertEqual(undo_answer['version'], 82)
            self.assertEqual(apply_answer, {'ok': False, 'error': 'version_conflict'}, apply_answer)
            with Peer(prep.port) as status_peer:
                status = status_peer.call('status')
            self.assertEqual(status['version'], 82)
            self.assertEqual(status['undo_commits'], 0)
        finally:
            winner_undo.sock.close()
            contender.sock.close()
            prep.server.reap(signal.SIGTERM)


if __name__ == '__main__':
    unittest.main()
