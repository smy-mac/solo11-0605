"""Durable sliding window of ordinary commits that backs ``undo``.

The ``UNDO`` file in a data directory is an append-only sequence of
self-checksummed records.  It is independent of the per-generation
``gN.wal``/``gN.pages`` files, so a compaction (which publishes a fresh
generation with only a checkpoint frame), a connection disconnect or a
process restart cannot shorten the accumulated undoable range.

Record kinds
------------
``commit``
    One ordinary ``apply`` batch: ``(before_version, after_version, rows)``
    with the exact submitted ``(key, delta)`` rows.  Ordinary batches advance
    the logical version by exactly one; a legal offset batch is recorded
    like any other commit and occupies one window slot.
``reset``
    Written before a durable undo publication whose new logical version is
    the record version.  It discards all older window history; recovery only
    honours it when the authoritative ROOT has reached that version (a
    reset written ahead of a publication that never committed is ignored).
``checkpoint``
    A self-contained snapshot of the current window, used to compact the
    file.  Recovery replaces its accumulated state with the embedded
    entries and then replays any later records.

Recovery reconciles every record against the authoritative ROOT logical
version: commit records whose ``after`` is ahead of ROOT describe an
attempt whose publication did not commit and are dropped.  The engine then
rewrites a clean checkpoint at open time, which also removes stale records
from failed attempts that reused a version number.
"""
import hashlib
import os
import struct
from pathlib import Path

from .tree import Corrupt

MAGIC = b'RMPU'
K_COMMIT = 1
K_RESET = 2
K_CHECKPOINT = 3

HEADER = struct.Struct('<4sBI')
COMMIT_HEAD = struct.Struct('<QQI')
RESET_BODY = struct.Struct('<Q')
ENTRY_HEAD = struct.Struct('<QQI')
DELTA = struct.Struct('<qq')
DIGEST_SIZE = 32

# Ordinary apply batches carry at most 32 rows; a checkpoint only embeds
# those ordinary entries.
MAX_ENTRY_ROWS = 32
# Rewrite the journal as one checkpoint once it holds this many frames.
CHECKPOINT_FRAMES = 32


def digest(data):
    return hashlib.sha256(data).digest()


def _record(kind, payload):
    prefix = HEADER.pack(MAGIC, kind, len(payload)) + payload
    return prefix + digest(prefix)


def _encode_entries(entries):
    out = bytearray()
    for before, after, rows in entries:
        out += ENTRY_HEAD.pack(before, after, len(rows))
        out += b''.join(DELTA.pack(key, delta) for key, delta in rows)
    return bytes(out)


def _decode_rows(buffer, offset, count):
    rows = []
    for _ in range(count):
        key, delta = DELTA.unpack_from(buffer, offset)
        offset += DELTA.size
        rows.append((key, delta))
    return rows, offset


class UndoLog:
    """Append-only undo window journal backed by ``UNDO`` in ``directory``."""

    def __init__(self, directory):
        self.path = Path(directory) / 'UNDO'
        self.tmp = Path(directory) / 'UNDO.tmp'
        self.frames = 0

    # -- low level persistence -------------------------------------------------

    def _append(self, kind, payload):
        record = _record(kind, payload)
        with self.path.open('ab', buffering=0) as handle:
            written = handle.write(record)
            if written != len(record):
                raise OSError('short write')
            os.fsync(handle.fileno())
        self.frames += 1

    def append_commit(self, before, after, rows):
        if not 1 <= len(rows) <= MAX_ENTRY_ROWS:
            raise Corrupt('undo_journal_batch')
        payload = COMMIT_HEAD.pack(before, after, len(rows))
        payload += b''.join(DELTA.pack(key, delta) for key, delta in rows)
        self._append(K_COMMIT, payload)

    def append_reset(self, version):
        self._append(K_RESET, RESET_BODY.pack(version))

    def write_checkpoint(self, version, chain):
        """Atomically replace the journal with one checkpoint record."""
        entries = tuple(chain[-8:])
        payload = RESET_BODY.pack(version) + _encode_entries(entries)
        record = _record(K_CHECKPOINT, payload)
        with self.tmp.open('wb', buffering=0) as handle:
            if handle.write(record) != len(record):
                raise OSError('short write')
            os.fsync(handle.fileno())
        os.replace(self.tmp, self.path)
        dirfd = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
        self.frames = 1

    def maybe_checkpoint(self, chain, version):
        if self.frames >= CHECKPOINT_FRAMES:
            self.write_checkpoint(version, chain)

    # -- recovery --------------------------------------------------------------

    def load_window(self, current_version):
        """Return the visible suffix of ordinary commits as chain entries."""
        if not self.path.exists():
            self.frames = 0
            return []
        data = self.path.read_bytes()
        self.frames = 0
        chain = []
        offset = 0
        while offset < len(data):
            if len(data) - offset < HEADER.size + DIGEST_SIZE:
                raise Corrupt('undo_log_truncated')
            magic, kind, length = HEADER.unpack_from(data, offset)
            if magic != MAGIC:
                raise Corrupt('undo_log_magic')
            end = offset + HEADER.size + length + DIGEST_SIZE
            if length > (1 << 20) or end > len(data):
                raise Corrupt('undo_log_frame')
            prefix = data[offset:end - DIGEST_SIZE]
            if digest(prefix) != data[end - DIGEST_SIZE:end]:
                raise Corrupt('undo_log_checksum')
            payload_start = offset + HEADER.size
            payload = data[payload_start:payload_start + length]
            self.frames += 1
            if kind == K_COMMIT:
                before, after, count = COMMIT_HEAD.unpack_from(payload, 0)
                if count == 0 or count > MAX_ENTRY_ROWS or after != before + 1:
                    raise Corrupt('undo_log_commit')
                rows, pos = _decode_rows(payload, COMMIT_HEAD.size, count)
                if pos != length or any(delta == 0 for _, delta in rows):
                    raise Corrupt('undo_log_commit')
                # A record ahead of the authoritative root is an attempt that
                # never reached ROOT publication; drop it.
                if after <= current_version:
                    chain.append((before, after, tuple(rows)))
            elif kind == K_RESET:
                version, = RESET_BODY.unpack_from(payload, 0)
                if length != RESET_BODY.size:
                    raise Corrupt('undo_log_reset')
                if version <= current_version:
                    chain = []
            elif kind == K_CHECKPOINT:
                version, = RESET_BODY.unpack_from(payload, 0)
                pos = RESET_BODY.size
                entries = []
                while pos < length:
                    before, after, count = ENTRY_HEAD.unpack_from(payload, pos)
                    pos += ENTRY_HEAD.size
                    if count == 0 or count > MAX_ENTRY_ROWS or after != before + 1:
                        raise Corrupt('undo_log_checkpoint_entry')
                    rows, pos = _decode_rows(payload, pos, count)
                    if any(delta == 0 for _, delta in rows):
                        raise Corrupt('undo_log_checkpoint_entry')
                    entries.append((before, after, tuple(rows)))
                if pos != length:
                    raise Corrupt('undo_log_checkpoint')
                chain = entries
            else:
                raise Corrupt('undo_log_kind')
            offset = end
        return chain[-8:]
