import io
import threading
import unittest

from ranked_multiset_pages.service import LENGTH, Supervision, Writer, receive
from tests.support import wait_until


class Stream:
    def __init__(self, source):
        self.stream = io.BytesIO(source)

    def recv(self, size):
        return self.stream.read(size)

    def recv_into(self, view):
        return self.stream.readinto(view[:1])

    def settimeout(self, seconds):
        assert seconds > 0


class ProtocolTests(unittest.TestCase):
    def test_eof_and_frame_limit_before_body(self):
        self.assertIsNone(receive(Stream(b'')))
        for raw in [b'\x00', LENGTH.pack(100)+b'{', LENGTH.pack(65537)]:
            with self.assertRaises(EOFError):
                receive(Stream(raw))
        value = b'{"op":"status"}'
        self.assertEqual(receive(Stream(LENGTH.pack(len(value))+value)), {'op': 'status'})

    def test_compact_in_flight_rejects_extra_compaction(self):
        compact_started = threading.Event()
        compact_resume = threading.Event()

        class Sink:
            _state = threading.Lock()

            @property
            def state(self):
                return self._state

            def compact(self, *, deadline):
                compact_started.set()
                compact_resume.wait(5)
                return {'version': 1, 'generation': 2}

            def maintain(self):
                pass

        writer = Writer(Sink(), Supervision())
        results = {}
        writer.start()
        compact = threading.Thread(target=lambda: results.setdefault(
            'compact', writer.submit({'op': 'compact'})))
        try:
            compact.start()
            self.assertTrue(compact_started.wait(2))
            wait_until(lambda: writer.compact is not None, 2)
            # The extra request is rejected immediately and never cancels
            # the compaction already in flight.
            self.assertEqual(writer.submit({'op': 'compact'}), {'ok': False, 'error': 'busy'})
            self.assertIsNotNone(writer.compact)
        finally:
            compact_resume.set()
            writer.stop()
            compact.join(2)
            writer.join(2)
        self.assertFalse(writer.is_alive())
        self.assertEqual(results['compact'], {'ok': True, 'version': 1, 'generation': 2})

    def test_stop_cancels_queued_writer(self):
        started = threading.Event()
        resume = threading.Event()
        calls = []

        class Sink:
            _state = threading.Lock()

            @property
            def state(self):
                return self._state

            def apply(self, expected, changes, *, deadline):
                calls.append(expected)
                started.set()
                assert resume.wait(5)
                return {'version': expected+1}

            def maintain(self):
                pass

        writer = Writer(Sink(), Supervision())
        results = {}

        def submit(name, expected):
            results[name] = writer.submit(dict(op='apply', expected=expected, changes=[[1, 1]]))

        writer.start()
        active = threading.Thread(target=submit, args=('active', 1))
        active.start()
        queued = threading.Thread(target=submit, args=('queued', 2))
        try:
            self.assertTrue(started.wait(2))
            queued.start()
            wait_until(lambda: len(writer.queue) == 1, 2)
            writer.stop()
            queued.join(2)
            self.assertFalse(queued.is_alive())
            self.assertEqual(results['queued'], {'ok': False, 'error': 'unavailable'})
        finally:
            writer.stop()
            resume.set()
            active.join(2)
            if queued.ident is not None:
                queued.join(2)
            writer.join(2)
        self.assertFalse(writer.is_alive())
        self.assertEqual(calls, [1])
        self.assertEqual(results['active'], {'ok': True, 'version': 2})
